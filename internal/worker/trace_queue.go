package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// One due key per operation. Appends sort by sequence and then digest,
// ahead of every terminal record, even if they share a millisecond. A
// blocked operation does not block a different operation's archive.
var (
	traceReady   = []byte("diagnostic_schedule.v2")
	tracePending = []byte("diagnostic_records.v2")
	// The first due key of a fresh group, indexed by operation, permits
	// a terminal or parked turn to wake a partial batch without scanning.
	traceGathering = []byte("diagnostic_gathering.v2")
)

const (
	traceSenders        = 4
	traceBatchSteps     = 64
	traceBatchBytes     = 1 << 20
	traceControlReserve = 1 << 20
	traceGatherWindow   = 10 * time.Second
	traceTerminalDelay  = 250 * time.Millisecond
)

type traceRecord struct {
	seq  uint64
	data []byte // kind byte followed by the immutable wire payload
}

func dueKey(at time.Time, id []byte) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(at.UnixMilli())), id...)
}
func traceKey(id []byte, r traceRecord) []byte {
	key := make([]byte, 0, sha256.Size*2+9)
	key = append(key, id...)
	key = append(key, r.data[0])
	key = binary.BigEndian.AppendUint64(key, r.seq)
	return append(key, sum(r.data)...)
}

func moreRecords(q *bolt.Bucket, id []byte) bool {
	k, _ := q.Cursor().Seek(id)
	return bytes.HasPrefix(k, id)
}

func enqueueTrace(tx *bolt.Tx, id []byte, r traceRecord) error {
	q := tx.Bucket(tracePending)
	key := traceKey(id, r)
	if q.Get(key) != nil {
		return nil
	}
	if !moreRecords(q, id) {
		// Coalesce from first arrival, never extend the window for later
		// steps. This does not defer ongoing drains or change retry backoff.
		due := dueKey(time.Now().Add(traceGatherWindow), id)
		if err := tx.Bucket(traceGathering).Put(id, due); err != nil {
			return err
		}
		if err := tx.Bucket(traceReady).Put(due, []byte{0, 0}); err != nil {
			return err
		}
	}
	if err := q.Put(key, r.data); err != nil {
		return err
	}
	return q.SetSequence(q.Sequence() + uint64(len(key)+len(r.data)))
}

func flushPartial(tx *bolt.Tx, id []byte) error {
	groups := tx.Bucket(traceGathering)
	old := groups.Get(id)
	if old == nil {
		return nil
	}
	soon := dueKey(time.Now().Add(traceTerminalDelay), id)
	q := tx.Bucket(traceReady)
	if bytes.Compare(old, soon) > 0 && q.Get(old) != nil {
		if err := q.Delete(old); err != nil {
			return err
		}
		if err := q.Put(soon, []byte{0, 0}); err != nil {
			return err
		}
	}
	return groups.Delete(id)
}

// Diagnostics share the business checkpoint transaction. No synchronous
// upload, reconstruction of history or separate fsync is needed. Reserve
// a bounded control budget for explicit loss markers and terminal records.
func putDiagnostics(tx *bolt.Tx, j *job) error {
	flush := j.TraceSeq > 0 && (j.Phase == committing || j.Phase == notifying || j.Phase == parking)
	if len(j.traceRecords) == 0 && !flush {
		return nil
	}
	pending := tx.Bucket(tracePending)
	id := sum([]byte(j.Operation))
	for _, r := range j.traceRecords {
		flush = flush || r.data[0] == 2
		size := pending.Sequence() + tx.Bucket(traceDue).Sequence() + uint64(len(r.data)+2*sha256.Size+9)
		if size > traceLimit && (r.data[0] == 1 || size > traceLimit+traceControlReserve) {
			j.TraceIncomplete = true
			// If even the reserved control budget is exhausted, the host's
			// independent settlement check reports the absent terminal.
			if _, err := tx.Bucket(traceLoss).NextSequence(); err != nil {
				return err
			}
			continue
		}
		if r.data[0] == 2 && j.TraceIncomplete {
			if err := tx.Bucket(traceLoss).Put(id, []byte{1}); err != nil {
				return err
			}
		}
		if err := enqueueTrace(tx, id, r); err != nil {
			return err
		}
	}
	if flush {
		return flushPartial(tx, id)
	}
	return nil
}

// Upgrade only undelivered originals. A cold worker never scans a trace,
// including on a restart with a large backlog. Migration is bounded per
// transaction and runs on the asynchronous delivery path.
func (s *Service) migrateDiagnostics() error {
	return s.store.db.Update(func(tx *bolt.Tx) error {
		old := tx.Bucket(traceDue)
		n := 0
		for i := 0; i < traceBatchSteps && n < traceBatchBytes; i++ {
			key, raw := old.Cursor().First()
			if key == nil {
				break
			}
			var op string
			r := traceRecord{data: bytes.Clone(raw)}
			if len(raw) > 1 && raw[0] == 1 {
				b := new(v1.TraceBatch)
				if proto.Unmarshal(raw[1:], b) == nil && len(b.Steps) > 0 {
					op, r.seq = b.OperationId, b.Steps[0].Seq
				}
			} else if len(raw) > 1 && raw[0] == 2 {
				seal := new(v1.TraceSeal)
				if proto.Unmarshal(raw[1:], seal) == nil {
					op, r.seq = seal.OperationId, seal.ExpectedSeq
				}
			}
			loss := tx.Bucket(traceLoss)
			if op != "" {
				id := sum([]byte(op))
				if loss.Get([]byte(op)) != nil {
					if err := loss.Put(id, []byte{1}); err != nil {
						return err
					}
					if err := loss.Delete([]byte(op)); err != nil {
						return err
					}
				}
				if err := enqueueTrace(tx, id, r); err != nil {
					return err
				}
			} else if _, err := loss.NextSequence(); err != nil {
				return err
			}
			n += len(raw)
			if err := old.Delete(key); err != nil {
				return err
			}
		}
		if uint64(n) > old.Sequence() {
			return errors.New("invalid diagnostic backlog size")
		}
		return old.SetSequence(old.Sequence() - uint64(n))
	})
}
