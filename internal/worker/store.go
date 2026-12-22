// Package worker runs claimed turns. The local journal owns dispatch, never
// conversation history: only the host can settle a turn and publish its IDs.
package worker

import (
	"bytes"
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
	targets     = []byte("inbox.v1")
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
	running    phase = "running"
	parking    phase = "parking"
	parked     phase = "parked"
)

type job struct {
	MirrorStarted                              int64  `json:",omitempty"`
	SharedID                                   string `json:",omitempty"`
	TransferEpoch, TransferTrace               uint64 `json:",omitempty"`
	MissingCheckpoint                          bool   `json:",omitempty"`
	DeviceAuthority                            string
	AgentAuthority                             string
	Turn, ClaimID                              string
	Generation, Seen                           uint64
	Phase                                      phase
	Epoch, Revision                            uint64
	Operation, User, Topic, Agent, Attempt     string
	Commit                                     []byte
	FinalID, Reason                            string
	EventTime                                  int64
	Retries                                    uint32
	Due                                        int64
	WorkspaceKey, Workspace, Assistant, Source string
	Viewer, Scope                              string
	OriginActionID                             string
	PublicSeq                                  uint64
	RouteVersion, ViewSeq, TraceSeq, Pending   uint64
	Extended                                   bool
	Resume, Park                               []byte
	FinalRevision                              uint64
	TraceIncomplete                            bool
	traceRecords                               []traceRecord
	RecordRevision                             uint64
	writes                                     *changes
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
		for _, b := range [][]byte{meta, jobs, due, rejected, targets, traceDue, traceLoss, tracePending, traceReady, traceGathering, segments} {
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
	_, err := s.enqueueTarget(w)
	return err
}

// The inbox target is independent of the running job's last-applied sequence.
// An in-flight checkpoint must never overwrite a concurrent wake.
func (s *journal) enqueueTarget(w *v1.WakeRequest) (uint64, error) {
	j := job{Turn: w.TurnId, Generation: w.Generation, Seen: w.AcceptedSeq, ClaimID: newID(), Phase: claim, Due: time.Now().UnixNano(), WorkspaceKey: w.WorkspaceKey, RouteVersion: w.RouteVersion}
	highest := w.AcceptedSeq
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(jobs)
		inbox := tx.Bucket(targets)
		if current := inbox.Get(j.key()); len(current) == 8 {
			highest = max(highest, binary.BigEndian.Uint64(current))
		}
		if err := inbox.Put(j.key(), binary.BigEndian.AppendUint64(nil, highest)); err != nil {
			return err
		}
		if raw := b.Get(j.key()); raw != nil {
			var existing job
			if err := json.Unmarshal(raw, &existing); err != nil {
				return err
			}
			if existing.WorkspaceKey != "" && j.WorkspaceKey != "" && existing.WorkspaceKey != j.WorkspaceKey {
				return errMismatch
			}
			if max(1, existing.RouteVersion) != max(1, j.RouteVersion) {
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
	return highest, err
}

func (s *journal) target(j *job) uint64 {
	var seq uint64
	_ = s.db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(targets).Get(j.key()); len(raw) == 8 {
			seq = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return seq
}

func save(tx *bolt.Tx, j *job) error {
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	if err := tx.Bucket(jobs).Put(j.key(), raw); err != nil {
		return err
	}
	return tx.Bucket(due).Put(j.index(), []byte(j.WorkspaceKey))
}

func (s *journal) next(active map[string]bool) (*job, error) {
	return s.nextFair(active, nil, "")
}

// Choose the least represented runnable workspace, oldest job first.
// Single-slot workers also rotate away from the previous workspace. The
// index holds only a scope digest, so a large queued Commit is decoded once,
// never for each skipped job. Older journals use one anonymous FIFO group.
func (s *journal) nextFair(active map[string]bool, counts map[string]int, last string) (*job, error) {
	var pending *job
	err := s.db.View(func(tx *bolt.Tx) error {
		var key []byte
		var group string
		best := int(^uint(0) >> 1)
		now := uint64(time.Now().UnixNano())
		c := tx.Bucket(due).Cursor()
		for idx, scope := c.First(); idx != nil; idx, scope = c.Next() {
			if len(idx) < 8 {
				return errCorrupt
			}
			if binary.BigEndian.Uint64(idx) > now {
				break
			}
			if active[string(idx[8:])] {
				continue
			}
			candidate := string(scope)
			score := counts[candidate]
			// For equal occupancy, advance in circular scope-key order. A
			// burst in two busy queues cannot keep a third queue waiting.
			if score > best || score == best && (last == "" || candidate == group ||
				(candidate > last) == (group > last) && candidate > group ||
				candidate <= last && group > last) {
				continue
			}
			key, best, group = idx[8:], score, candidate
			if score == 0 && last == "" {
				break
			}
		}
		if key == nil {
			return nil
		}
		pending = &job{}
		return json.Unmarshal(tx.Bucket(jobs).Get(key), pending)
	})
	return pending, err
}

func (s *journal) update(j *job, delay time.Duration) error {
	old := j.index()
	revision := j.RecordRevision
	j.Due = time.Now().Add(delay).UnixNano()
	err := s.db.Update(func(tx *bolt.Tx) error {
		if key, _ := tx.Bucket(due).Cursor().Seek(old); !bytes.Equal(key, old) {
			return errSuperseded
		}
		if err := tx.Bucket(due).Delete(old); err != nil {
			return err
		}
		if err := putSegments(tx, j); err != nil {
			return err
		}
		if err := putDiagnostics(tx, j); err != nil {
			return err
		}
		return save(tx, j)
	})
	if err != nil {
		j.Due = int64(binary.BigEndian.Uint64(old))
		j.RecordRevision = revision
	} else {
		j.traceRecords = nil
		j.writes = nil
	}
	return err
}

func (s *journal) remove(j *job, reason string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(jobs)
		if b.Get(j.key()) == nil {
			return nil
		}
		if key, _ := tx.Bucket(due).Cursor().Seek(j.index()); !bytes.Equal(key, j.index()) {
			return errSuperseded
		}
		if err := tx.Bucket(segments).DeleteBucket(j.key()); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
			return err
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
		inbox := tx.Bucket(targets)
		if raw := inbox.Get(j.key()); j.Phase == parked && len(raw) == 8 && binary.BigEndian.Uint64(raw) > j.Seen {
			return save(tx, &job{Turn: j.Turn, Generation: j.Generation, Seen: binary.BigEndian.Uint64(raw), WorkspaceKey: j.WorkspaceKey, RouteVersion: j.RouteVersion, ClaimID: newID(), Phase: claim, Due: time.Now().UnixNano()})
		}
		if err := inbox.Delete(j.key()); err != nil {
			return err
		}
		if err := b.Delete(j.key()); err != nil {
			return err
		}
		return b.SetSequence(b.Sequence() - 1)
	})
}
