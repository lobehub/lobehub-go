// Package worker runs claimed turns. The local journal owns dispatch, never
// conversation history: only the host can settle a turn and publish its IDs.
package worker

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	bolt "go.etcd.io/bbolt"
)

var (
	jobs        = []byte("turns.v1")
	due         = []byte("due.v1")
	meta        = []byte("meta.v1")
	rejected    = []byte("rejected.v1")
	workerKey   = []byte("worker")
	errFull     = errors.New("queue full")
	errMismatch = errors.New("wake conflicts with existing turn")
)

type phase string

const (
	claim      phase = "claim"
	dispatched phase = "dispatched"
	committing phase = "committing"
	notifying  phase = "notifying"
)

type job struct {
	Turn, ClaimID                          string
	Generation, Seen                       uint64
	Phase                                  phase
	Epoch, Revision                        uint64
	Operation, User, Topic, Agent, Attempt string
	Commit                                 []byte
	FinalID, Reason                        string
	EventTime                              int64
	Retries                                uint32
	Due                                    int64
}

type journal struct {
	db       *bolt.DB
	workerID string
	capacity int
}

func newID() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(id[:])
}

func openJournal(path string, capacity int) (*journal, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	s := &journal{db: db, capacity: capacity}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{meta, jobs, due, rejected} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		m := tx.Bucket(meta)
		s.workerID = string(m.Get(workerKey))
		if s.workerID == "" {
			s.workerID = "worker-" + newID()
			return m.Put(workerKey, []byte(s.workerID))
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (j *job) key() []byte { return []byte(fmt.Sprintf("%d/%s", j.Generation, j.Turn)) }
func (j *job) index() []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(j.Due)), j.key()...)
}

func (s *journal) enqueue(w *v1.WakeRequest) error {
	j := job{Turn: w.TurnId, Generation: w.Generation, Seen: w.AcceptedSeq, ClaimID: newID(), Phase: claim, Due: time.Now().UnixNano()}
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(jobs)
		if raw := b.Get(j.key()); raw != nil {
			var existing job
			if err := json.Unmarshal(raw, &existing); err != nil {
				return err
			}
			if existing.Seen != j.Seen {
				return errMismatch
			}
			return nil
		}
		if b.Sequence() >= uint64(s.capacity) {
			return errFull
		}
		if _, err := b.NextSequence(); err != nil {
			return err
		}
		return save(tx, &j)
	})
}

func save(tx *bolt.Tx, j *job) error {
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	if err := tx.Bucket(jobs).Put(j.key(), raw); err != nil {
		return err
	}
	return tx.Bucket(due).Put(j.index(), nil)
}

func (s *journal) next(active map[string]bool) (*job, error) {
	var pending *job
	err := s.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(due).Cursor()
		now := uint64(time.Now().UnixNano())
		for idx, _ := cursor.First(); idx != nil; idx, _ = cursor.Next() {
			if binary.BigEndian.Uint64(idx) > now {
				break
			}
			if active[string(idx[8:])] {
				continue
			}
			var j job
			if err := json.Unmarshal(tx.Bucket(jobs).Get(idx[8:]), &j); err != nil {
				return err
			}
			pending = &j
			break
		}
		return nil
	})
	return pending, err
}

func (s *journal) update(j *job, delay time.Duration) error {
	old := j.index()
	j.Due = time.Now().Add(delay).UnixNano()
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(due).Delete(old); err != nil {
			return err
		}
		return save(tx, j)
	})
	if err != nil {
		j.Due = int64(binary.BigEndian.Uint64(old))
	}
	return err
}

func (s *journal) remove(j *job, reason string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(jobs)
		if b.Get(j.key()) == nil {
			return nil
		}
		if reason != "" {
			// Bounded, content-free audit trail. A permanently rejected
			// settlement cannot consume a slot in the live retry queue.
			q := tx.Bucket(rejected)
			seq, err := q.NextSequence()
			if err != nil {
				return err
			}
			record, err := json.Marshal(map[string]any{"turn": j.Turn, "claim": j.ClaimID, "attempt": j.Attempt, "phase": j.Phase, "code": reason, "at": time.Now().UnixMilli()})
			if err != nil {
				return err
			}
			if err = q.Put(binary.BigEndian.AppendUint64(nil, seq), record); err != nil {
				return err
			}
			if seq > 4096 {
				if err = q.Delete(binary.BigEndian.AppendUint64(nil, seq-4096)); err != nil {
					return err
				}
			}
		}
		if err := tx.Bucket(due).Delete(j.index()); err != nil {
			return err
		}
		if err := b.Delete(j.key()); err != nil {
			return err
		}
		return b.SetSequence(b.Sequence() - 1)
	})
}
