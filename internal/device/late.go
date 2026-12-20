package device

import (
	"encoding/binary"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Synchronous clients have no completion ACK/retry protocol. Once the
// waiting worker leaves, responsibility for any actual reply passes to the
// original journal owner. No evidence is inferred from timeout or cancel.
func (h *Hub) detach(r record) error {
	if r.Detached || r.Receipt != "" || r.Outcome.Status == "pending" {
		return nil
	}
	return h.update(r.Target, r.DispatchID, func(cur *record) error {
		if cur.Digest != r.Digest || cur.SessionEpoch != r.SessionEpoch {
			return errConflict
		}
		cur.Detached = true
		return nil
	})
}

func (h *Hub) wakeLate() {
	select {
	case h.late <- struct{}{}:
	default:
	}
}

// One bounded sender per shard. It sleeps without an open connection. A
// transient error leaves the dispatch ID in Bolt for the normal 15s sweep
// or a restart. Network I/O always happens outside of a storage transaction.
func (h *Hub) deliverLate() {
	startup := true
	for {
		var after []byte
		for h.ctx.Err() == nil {
			var r record
			now := time.Now()
			err := h.db.View(func(tx *bolt.Tx) error {
				cursor := tx.Bucket(lateReceipts).Cursor()
				for key, next := cursor.Seek(after); key != nil; key, next = cursor.Next() {
					if !startup && len(next) == 8 && binary.BigEndian.Uint64(next) > uint64(now.UnixMilli()) {
						continue
					}
					after = append(append([]byte(nil), key...), 0)
					rec, err := load(tx, key)
					if err != nil {
						return err
					}
					if rec.Receipt != "" || !rec.Direct || !rec.Detached || rec.Outcome.Status != "completed" ||
						time.UnixMilli(rec.DeadlineMS).Add(24*time.Hour).Before(now) {
						continue
					}
					r = rec
					break
				}
				return nil
			})
			if err != nil || r.DispatchID == "" {
				break
			}
			if h.deliver(r, r.Outcome.Result) == "retry" && h.ctx.Err() == nil {
				_ = h.db.Update(func(tx *bolt.Tx) error {
					index := tx.Bucket(lateReceipts)
					key := []byte(r.DispatchID)
					if index.Get(key) == nil {
						return nil
					}
					return index.Put(key, binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(10*time.Second).UnixMilli())))
				})
			}
		}
		startup = false
		select {
		case <-h.ctx.Done():
			return
		case <-h.late:
		}
	}
}
