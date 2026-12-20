package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type traceDelivery struct {
	backups              [][]byte
	mirror               bool
	id, due              []byte
	keys                 [][]byte
	size                 uint64
	failures, retryWidth byte
	batch                *v1.TraceBatch
	seal                 *v1.TraceSeal
	sealState            string
	invalid              bool
}

func (d *traceDelivery) read(tx *bolt.Tx) {
	q := tx.Bucket(tracePending)
	c := q.Cursor()
	limit := traceBatchSteps
	if d.retryWidth > 0 {
		limit = int(d.retryWidth)
	}
	for key, raw := c.Seek(d.id); bytes.HasPrefix(key, d.id) && len(d.keys) < limit; key, raw = c.Next() {
		if len(d.keys) > 0 && (len(raw) < 2 || raw[0] != 1 || d.size+uint64(len(raw)) > traceBatchBytes) {
			break
		}
		valid := len(key) == sha256.Size*2+9 && len(raw) > 1 && bytes.Equal(key[len(key)-sha256.Size:], sum(raw))
		if valid && raw[0] == 1 {
			b := new(v1.TraceBatch)
			valid = proto.Unmarshal(raw[1:], b) == nil && len(b.Steps) > 0 &&
				bytes.Equal(sum([]byte(b.OperationId)), d.id) && b.Steps[0].Seq == binary.BigEndian.Uint64(key[sha256.Size+1:])
			if valid {
				if d.batch == nil {
					d.batch = b
				} else {
					current := d.batch
					if current.Epoch != b.Epoch || current.OperationId != b.OperationId || current.TurnId != b.TurnId ||
						current.Schema != b.Schema || len(current.Steps)+len(b.Steps) > traceBatchSteps ||
						b.Steps[0].Seq != current.Steps[len(current.Steps)-1].Seq+1 {
						break
					}
					current.Steps = append(current.Steps, b.Steps...)
				}
			}
		} else if valid && raw[0] == 2 {
			d.seal = new(v1.TraceSeal)
			valid = proto.Unmarshal(raw[1:], d.seal) == nil && bytes.Equal(sum([]byte(d.seal.OperationId)), d.id)
			if tx.Bucket(traceLoss).Get(d.id) != nil || tx.Bucket(traceLoss).Get([]byte(d.seal.OperationId)) != nil {
				d.seal.Incomplete, d.seal.Reason = true, "diagnostic gap"
			}
		} else {
			valid = false
		}
		if !valid && len(d.keys) > 0 {
			break
		}
		d.invalid = !valid
		d.keys = append(d.keys, bytes.Clone(key))
		if d.mirror && valid && raw[0] == 1 {
			d.backups = append(d.backups, backupID(key, len(raw)))
		}
		d.size += uint64(len(key) + len(raw))
		if !valid || d.seal != nil {
			break
		}
	}
	if len(d.keys) > 1 {
		// No arrival after a failed request can change its identity. A crash
		// before recording a failure can regroup steps, which the host checks
		// individually by operation, sequence and digest.
		d.batch.BatchId = fmt.Sprintf("batch-%x", sum(bytes.Join(d.keys, nil)))
	}
}

func (d *traceDelivery) send(ctx context.Context, s *Service) error {
	if d.invalid {
		return invalid("damaged diagnostic record")
	}
	req, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var res *connect.Response[v1.TraceAck]
	var err error
	if d.batch != nil {
		res, err = s.traces.Append(req, request(d.batch, s.cfg.ServiceToken))
	} else {
		res, err = s.traces.Seal(req, request(d.seal, s.cfg.ServiceToken))
	}
	if err != nil {
		return err
	}
	if res == nil || res.Msg == nil || res.Msg.Version == "" {
		return errors.New("missing trace acknowledgement")
	}
	ack := res.Msg
	if d.batch != nil {
		if ack.AcceptedSeq < d.batch.Steps[len(d.batch.Steps)-1].Seq {
			return errors.New("short trace acknowledgement")
		}
	} else if ack.State != "incomplete" && (d.seal.Incomplete || ack.State != "pending" && (ack.State != "ready" || ack.CoveredSeq != d.seal.ExpectedSeq)) {
		return errors.New("unconfirmed diagnostic seal")
	} else {
		d.sealState = ack.State
	}
	return nil
}

func (d *traceDelivery) finish(tx *bolt.Tx, err error) error {
	schedule := tx.Bucket(traceReady)
	if schedule.Get(d.due) == nil {
		return errSuperseded
	}
	if e := tx.Bucket(traceGathering).Delete(d.id); e != nil {
		return e
	}
	if e := schedule.Delete(d.due); e != nil {
		return e
	}
	q := tx.Bucket(tracePending)
	next := time.Now()
	var failures, width byte
	code := connect.CodeOf(err)
	switch {
	case err != nil && len(d.keys) > 1 && (definitive(code) || code == connect.CodeResourceExhausted):
		// A malformed record must not discard healthy siblings.
		width = byte(len(d.keys) / 2)
	case err != nil && !definitive(code):
		next = next.Add((250 * time.Millisecond) << min(d.failures, 7))
		failures, width = min(d.failures+1, 7), byte(len(d.keys))
	default:
		loss := tx.Bucket(traceLoss)
		if err != nil {
			if _, e := loss.NextSequence(); e != nil {
				return e
			}
			if e := loss.Put(d.id, []byte{1}); e != nil {
				return e
			}
		}
		if d.seal != nil {
			if e := loss.Delete(d.id); e != nil {
				return e
			}
			if e := loss.Delete([]byte(d.seal.OperationId)); e != nil {
				return e
			}
		}
		if q.Sequence() < d.size {
			return errors.New("invalid trace backlog size")
		}
		for _, key := range d.keys {
			if q.Get(key) == nil {
				return errSuperseded
			}
			if e := q.Delete(key); e != nil {
				return e
			}
		}
		if e := q.SetSequence(q.Sequence() - d.size); e != nil {
			return e
		}
	}
	if !moreRecords(q, d.id) {
		return nil
	}
	return schedule.Put(dueKey(next, d.id), []byte{failures, width})
}

func (s *Service) shipDiagnostics(ctx context.Context) {
	defer s.wg.Done()
	idle := time.NewTicker(150 * time.Millisecond)
	defer idle.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		if s.shipDue(ctx, time.Now()) {
			continue
		}
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		case <-idle.C:
		}
	}
}

func (s *Service) shipDue(ctx context.Context, cutoff time.Time) bool {
	d := traceDelivery{mirror: s.shared != nil}
	var legacy bool
	// Serialize only selection. No bolt transaction, cursor or admission
	// lock crosses the RPC. A slow sink holds just one sender slot.
	s.tracePick.Lock()
	err := s.store.db.View(func(tx *bolt.Tx) error {
		if k, _ := tx.Bucket(traceDue).Cursor().First(); k != nil {
			legacy = true
			return nil
		}
		c := tx.Bucket(traceReady).Cursor()
		now := uint64(cutoff.UnixMilli())
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if len(k) != 8+sha256.Size || len(v) != 2 {
				return errCorrupt
			}
			if binary.BigEndian.Uint64(k) > now {
				break
			}
			if _, busy := s.traceSending.LoadOrStore(string(k[8:]), true); busy {
				continue
			}
			d.id, d.due = bytes.Clone(k[8:]), bytes.Clone(k)
			d.failures, d.retryWidth = v[0], v[1]
			d.read(tx)
			break
		}
		return nil
	})
	s.tracePick.Unlock()
	if legacy {
		return s.migrateDiagnostics() == nil
	}
	if err != nil || d.id == nil {
		return false
	}
	defer func() {
		s.tracePick.Lock()
		s.traceSending.Delete(string(d.id))
		s.tracePick.Unlock()
	}()
	if len(d.keys) == 0 {
		return false
	}
	start := time.Now()
	result := d.send(ctx, s)
	if d.batch != nil {
		s.elapsed(mAppend, start)
	} else if d.seal != nil {
		s.elapsed(mSeal, start)
	}
	if result != nil {
		s.metrics.uploadErrors.Add(1)
	}
	start = time.Now()
	persisted := s.store.db.Update(func(tx *bolt.Tx) error { return d.finish(tx, result) }) == nil
	s.elapsed(mConfirm, start)
	if persisted && result == nil {
		if d.mirror {
			s.shared.confirmed(ctx, d.backups)
		}
		if d.batch != nil {
			s.metrics.acknowledgedSteps.Add(uint64(len(d.batch.Steps)))
		}
		switch d.sealState {
		case "ready":
			s.metrics.sealReady.Add(1)
		case "pending":
			s.metrics.sealPending.Add(1)
		case "incomplete":
			s.metrics.sealIncomplete.Add(1)
		}
	}
	return persisted
}
