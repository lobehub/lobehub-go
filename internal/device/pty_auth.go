package device

import (
	"encoding/binary"
	"encoding/hex"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	ptyPath     = "/loop/v1/terminal-rpc"
	ptyAudience = issuer + ":terminal-rpc"
	ptyTimeout  = 15 * time.Second
)

var ptyNonces = []byte("device.terminal.nonces.v1")

// Only the host signs each exact operation, after checking the current user,
// enrollment and grant. Browser and binary exec tickets cannot name an RPC.
func (h *Hub) rpcClaims(raw, path string) (claims, bool) {
	var audience string
	switch path {
	case ptyPath:
		audience = ptyAudience
	case fileVersionPath:
		audience = fileVersionAudience
	default:
		return claims{}, false
	}
	c, ok := h.verify(raw, audience)
	if !ok || !validID(c.ID) || c.ExpiresAt.Sub(c.IssuedAt.Time) > 30*time.Second || c.TerminalID != "" || c.Access != "" || len(c.BodyDigest) != 64 {
		return claims{}, false
	}
	if c.DeviceOwnerID != "" || c.DeviceGrantRevision != "" {
		if !validID(c.DeviceOwnerID) || c.DeviceOwnerID == c.Subject || c.WorkspaceID == "" || len(c.DeviceGrantRevision) != 64 {
			return claims{}, false
		}
		if _, err := hex.DecodeString(c.DeviceGrantRevision); err != nil || c.DeviceGrantRevision != strings.ToLower(c.DeviceGrantRevision) {
			return claims{}, false
		}
		c.deviceOwner = c.DeviceOwnerID
	}
	return c, true
}

// Consume before sending, on the same fixed journal owner across replicas.
// A lost HTTP reply is never permission to create another shell or retype.
// The nonce index contains only hashes and expiry times.
func (h *Hub) reservePTY(req Request) error {
	if !req.Target.valid() || !validID(req.DispatchID) {
		return errConflict
	}
	return h.db.Batch(func(tx *bolt.Tx) error {
		now := time.Now()
		if req.DeadlineMS <= now.UnixMilli() || req.DeadlineMS > now.Add(30*time.Second).UnixMilli() {
			return errConflict
		}
		if err := h.checkRoute(tx, req, false); err != nil {
			return err
		}
		b := tx.Bucket(ptyNonces)
		for range 16 {
			k, v := b.Cursor().First()
			if len(k) < 10 || k[0] != 'e' || binary.BigEndian.Uint64(k[1:]) > uint64(now.UnixMilli()) {
				break
			}
			expiredKey := append([]byte(nil), k...)
			if err := b.Delete(v); err != nil {
				return err
			}
			if err := b.Delete(expiredKey); err != nil {
				return err
			}
		}
		key := []byte("n" + digest(indexKey(req.Target, req.DispatchID)))
		if b.Get(key) != nil {
			return errConflict
		}
		expiry := binary.BigEndian.AppendUint64([]byte{'e'}, uint64(req.DeadlineMS))
		expiry = append(expiry, key...)
		if err := b.Put(expiry, key); err != nil {
			return err
		}
		return b.Put(key, []byte{1})
	})
}
