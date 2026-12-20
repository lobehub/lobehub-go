package device

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Only dispatch evidence and the projected response are retained. Do not
// persist device credentials, tool arguments, target URLs or raw prompts.
type record struct {
	Revision uint64
	Request
	Digest        string
	SessionDigest string `json:"sessionDigest,omitempty"`
	Outcome       Result
	Receipt       string
	Detached      bool `json:"detached,omitempty"`
	Direct        bool `json:"direct,omitempty"`
}

var (
	actions      = []byte("device.actions.v1")
	calls        = []byte("device.calls.v1")
	expiry       = []byte("device.expiry.v1")
	sessions     = []byte("device.sessions.v1")
	unsettled    = []byte("device.unsettled.v1")
	lateReceipts = []byte("device.late.v1")
	errConflict  = errors.New("conflict")
	errMissing   = errors.New("unregistered")
)

func open(path string) (*bolt.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	db.MaxBatchDelay = time.Millisecond
	if err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{actions, calls, expiry, sessions, unsettled, lateReceipts, ptyNonces} {
			if _, e := tx.CreateBucketIfNotExists(name); e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func digest(raw []byte) string {
	d := sha256.Sum256(raw)
	return hex.EncodeToString(d[:])
}

func callKey(op, tool string) []byte { return []byte(op + "\x00" + tool) }
func indexKey(t Target, id string) []byte {
	return []byte(t.UserID + "\x00" + t.WorkspaceID + "\x00" + t.DeviceID + "\x00" + id)
}
func save(tx *bolt.Tx, r record) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	index := indexKey(r.Target, r.DispatchID)
	if r.Outcome.Status == "completed" {
		err = tx.Bucket(unsettled).Delete(index)
	} else {
		err = tx.Bucket(unsettled).Put(index, []byte(r.DispatchID))
	}
	if err != nil {
		return err
	}
	return tx.Bucket(actions).Put([]byte(r.DispatchID), raw)
}
func load(tx *bolt.Tx, key []byte) (record, error) {
	var r record
	raw := tx.Bucket(actions).Get(key)
	if raw == nil {
		return r, errMissing
	}
	err := json.Unmarshal(raw, &r)
	return r, err
}

// An epoch alone cannot distinguish a reconnect on an old rolling replica.
// Record the highest route per target at the fixed shard, in the same
// transaction as the epoch. A Redis loss must not undo this decision. A
// fully stopped standalone process has no competing ingress generations.
func (h *Hub) checkRoute(tx *bolt.Tx, req Request, advance bool) error {
	if h.replicas == nil {
		return nil
	}
	version := max(1, req.RouteVersion)
	bucket := tx.Bucket(sessions)
	key := []byte(routeID(req.Target))
	floor := uint64(1)
	if raw := bucket.Get(key); raw != nil {
		if len(raw) != 8 {
			return errConflict
		}
		floor = binary.BigEndian.Uint64(raw)
	}
	if version < floor || version > 1<<53-1 {
		return errConflict
	}
	if advance && version > floor {
		return bucket.Put(key, binary.BigEndian.AppendUint64(nil, version))
	}
	return nil
}

// Register before the first byte leaves the gateway. An uncertain delivery
// survives process restarts and must never be converted to a fresh dispatch.
func (h *Hub) reserveLocal(request Request, fingerprint, sessionDigest string) (record, bool, error) {
	var r record
	created := false
	err := h.db.Update(func(tx *bolt.Tx) error {
		id := []byte(request.DispatchID)
		old, err := load(tx, id)
		if err == nil {
			if old.Digest != fingerprint {
				return errConflict
			}
			r = old
			return nil
		}
		if !errors.Is(err, errMissing) {
			return err
		}
		if err := h.checkRoute(tx, request, false); err != nil {
			return err
		}
		key := callKey(request.OperationID, request.ToolCallID)
		if tx.Bucket(calls).Get(key) != nil {
			return errConflict
		}
		if err = tx.Bucket(calls).Put(key, id); err != nil {
			return err
		}
		request.Arguments = nil
		r = record{Request: request, Digest: fingerprint, SessionDigest: sessionDigest, Outcome: Result{Status: "unknown"}}
		if err = save(tx, r); err != nil {
			return err
		}
		until := time.UnixMilli(request.DeadlineMS).Add(24 * time.Hour).UnixMilli()
		index := append(binary.BigEndian.AppendUint64(nil, uint64(until)), id...)
		created = true
		return tx.Bucket(expiry).Put(index, nil)
	})
	return r, created, err
}

func (h *Hub) findLocal(t Target, id, op, tool string) (record, error) {
	var r record
	err := h.db.View(func(tx *bolt.Tx) error {
		key := []byte(id)
		if id == "" {
			key = tx.Bucket(calls).Get(callKey(op, tool))
			if key == nil {
				return errMissing
			}
		}
		var err error
		r, err = load(tx, key)
		if err != nil {
			return err
		}
		if r.Target != t || op != "" && op != r.OperationID || tool != "" && tool != r.ToolCallID {
			return errMissing
		}
		return nil
	})
	return r, err
}

func (h *Hub) updateLocal(t Target, id string, change func(*record) error) error {
	return h.db.Update(func(tx *bolt.Tx) error {
		r, err := load(tx, []byte(id))
		if err != nil {
			return err
		}
		if r.Target != t {
			return errMissing
		}
		if err = change(&r); err != nil {
			return err
		}
		if r.Detached && r.Direct && r.Outcome.Status == "completed" {
			idx := tx.Bucket(lateReceipts)
			key := []byte(id)
			if r.Receipt != "" {
				if err = idx.Delete(key); err != nil {
					return err
				}
			} else if idx.Get(key) == nil {
				if err = idx.Put(key, []byte{}); err != nil {
					return err
				}
				tx.OnCommit(h.wakeLate)
			}
		}
		r.Revision++
		return save(tx, r)
	})
}

// Bound cleanup work without scanning the device population.
func (h *Hub) prune(now time.Time) error {
	return h.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(expiry)
		for range 256 {
			key, _ := b.Cursor().First()
			if key == nil || binary.BigEndian.Uint64(key) > uint64(now.UnixMilli()) {
				break
			}
			idx := append([]byte(nil), key...)
			r, err := load(tx, idx[8:])
			if err != nil {
				return err
			}
			if err = tx.Bucket(calls).Delete(callKey(r.OperationID, r.ToolCallID)); err != nil {
				return err
			}
			if err = tx.Bucket(actions).Delete(idx[8:]); err != nil {
				return err
			}
			if r.Detached && r.Direct {
				if err = tx.Bucket(lateReceipts).Delete(idx[8:]); err != nil {
					return err
				}
			}
			if err = tx.Bucket(unsettled).Delete(indexKey(r.Target, r.DispatchID)); err != nil {
				return err
			}
			if err = b.Delete(idx); err != nil {
				return err
			}
		}
		return nil
	})
}
