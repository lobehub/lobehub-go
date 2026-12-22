package worker

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/json"
	"io"
	"strconv"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Only the bounded private delta and immutable iteration records are portable.
// There is no plan, static history, authority token or diagnostic data here.
const (
	snapshotBytes    = 6 << 20
	maxSnapshotInput = 12 << 20
	maxSnapshotPlain = 18 << 20
)

type snapshotWork struct {
	ref  *v1.RecoveryObjectRef
	data snapshotParts
}
type snapshotParts struct {
	Head, Cursor  []byte
	Runs, Actions [][]byte
}

func (t *turn) recoveryRef() *v1.RecoveryObjectRef {
	j := t.j
	return &v1.RecoveryObjectRef{TurnId: j.Turn, Generation: j.Generation, Epoch: j.Epoch,
		WorkerId: t.store.workerID, ClaimId: j.ClaimID}
}

// The common path performs no object IO. At most two bounded copies can
// be outstanding per worker. Snapshot at the first completed iteration, then
// geometrically or after five minutes of progress on a long turn.
func (t *turn) offerSnapshot(h checkpointHead, signed []byte) {
	if h.Runs < 1 || (t.snapshotRun > 0 && h.Runs < t.snapshotRun*2 && time.Since(t.snapshotAt) < 5*time.Minute) {
		return
	}
	c := t.shared
	t.snapshotAt, t.snapshotRun = time.Now(), h.Runs
	select {
	case c.snapshotSlots <- struct{}{}:
	default:
		c.snapshotsDropped.Add(1)
		return
	}
	work, err := t.captureSnapshot(h, signed)
	if err != nil {
		<-c.snapshotSlots
		c.snapshotsDropped.Add(1)
		return
	}
	c.pendingSnapshots <- work
}

func (t *turn) captureSnapshot(h checkpointHead, signed []byte) (snapshotWork, error) {
	w := snapshotWork{ref: t.recoveryRef()}
	w.ref.Revision = h.Revision
	size := len(signed)
	w.data.Head = signed
	err := t.store.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(segments).Bucket(t.j.key())
		var m manifest
		if b == nil || json.Unmarshal(b.Get(manifestKey), &m) != nil || m.Claim != h.Claim || m.Revision != h.Revision || m.Runs != h.Runs || m.Actions != h.Actions {
			return errCorrupt
		}
		get := func(kind byte, n int) ([]byte, error) {
			key := partID(kind, n)
			data := b.Get(key)
			size += len(data)
			if size > maxSnapshotInput || !validPart(key, data) {
				return nil, errCorrupt
			}
			return data, nil
		}
		raw, e := get('d', 0)
		if e != nil {
			return e
		}
		w.data.Cursor = bytes.Clone(raw)
		for i := range h.Runs {
			raw, e = get('r', i)
			if e != nil {
				return e
			}
			w.data.Runs = append(w.data.Runs, bytes.Clone(raw))
		}
		for i := range h.Actions {
			raw, e = get('a', i)
			if e != nil {
				return e
			}
			a := new(v1.Action)
			if e = proto.Unmarshal(raw[sha256.Size:], a); e != nil {
				return e
			}
			data, e := json.Marshal(observed(a))
			if e != nil {
				return e
			}
			w.data.Actions = append(w.data.Actions, data)
		}
		return nil
	})
	return w, err
}

func (c *sharedJournal) snapshotCipher(ref *v1.RecoveryObjectRef) (cipher.AEAD, []byte, error) {
	key, err := hkdf.Key(sha256.New, c.signingKey, nil, "lobehub.loop.recovery.v1", 32)
	if err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, nil, err
	}
	binding, err := json.Marshal([]any{c.deployment, ref.TurnId, ref.Generation, ref.Epoch, ref.ClaimId, ref.Revision})
	return aead, binding, err
}

func (c *sharedJournal) encodeSnapshot(w snapshotWork) (*v1.RecoveryObject, error) {
	raw, err := json.Marshal(w.data)
	if err != nil || len(raw) > maxSnapshotPlain {
		return nil, errCorrupt
	}
	var compressed bytes.Buffer
	writer, err := zlib.NewWriterLevel(&compressed, zlib.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err = writer.Write(raw); err != nil {
		return nil, err
	}
	if err = writer.Close(); err != nil {
		return nil, err
	}
	aead, binding, err := c.snapshotCipher(w.ref)
	if err != nil {
		return nil, err
	}
	if compressed.Len()+aead.Overhead() > snapshotBytes {
		return nil, errCorrupt
	}
	body := aead.Seal(nil, nil, compressed.Bytes(), binding)
	ref := proto.CloneOf(w.ref)
	ref.Digest = fingerprint(body)
	return &v1.RecoveryObject{Ref: ref, Body: body}, nil
}

func (s *Service) writeSnapshots(ctx context.Context) {
	defer s.wg.Done()
	c := s.shared
	for {
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		case work := <-c.pendingSnapshots:
			if s.publishSnapshot(ctx, work) {
				c.snapshotsSaved.Add(1)
			} else {
				c.snapshotsDropped.Add(1)
			}
			<-c.snapshotSlots
		}
	}
}

func (s *Service) publishSnapshot(ctx context.Context, w snapshotWork) bool {
	obj, err := s.shared.encodeSnapshot(w)
	if err != nil {
		return false
	}
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	reply, err := s.snapshots.Store(call, request(obj, s.cfg.ServiceToken))
	return err == nil && proto.Equal(reply.Msg, obj.Ref)
}

func (t *turn) loadSnapshot() (*checkpointHead, *v1.RecoveryDelta, error) {
	ctx, cancel := t.checkpointContext()
	defer cancel()
	res, err := t.snapshots.Fetch(ctx, request(t.recoveryRef(), t.cfg.ServiceToken))
	if err != nil {
		return nil, nil, err
	}
	return t.openSnapshot(res.Msg)
}

func (t *turn) openSnapshot(obj *v1.RecoveryObject) (*checkpointHead, *v1.RecoveryDelta, error) {
	ref, src := obj.GetRef(), t.input.LeaseTransfer
	if ref == nil || src == nil || ref.TurnId != t.j.Turn || ref.Generation != src.PriorGeneration || ref.Epoch != src.PriorEpoch ||
		ref.ClaimId != src.PriorClaimId || ref.Revision == 0 || len(obj.Body) > snapshotBytes || ref.Digest != fingerprint(obj.Body) {
		return nil, nil, errCorrupt
	}
	aead, binding, err := t.shared.snapshotCipher(ref)
	if err != nil {
		return nil, nil, err
	}
	packed, err := aead.Open(nil, nil, obj.Body, binding)
	if err != nil {
		return nil, nil, errCorrupt
	}
	r, err := zlib.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, nil, errCorrupt
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, maxSnapshotPlain+1))
	var data snapshotParts
	if err != nil || len(raw) > maxSnapshotPlain || json.Unmarshal(raw, &data) != nil {
		return nil, nil, errCorrupt
	}
	if len(data.Runs) > int(t.input.GetPlan().GetBudget().GetMaxRuns()) || len(data.Actions) > len(t.input.GetRecovery().GetActions()) {
		return nil, nil, errCorrupt
	}
	blob := map[string]string{"head": string(data.Head), "revision": strconv.FormatUint(ref.Revision, 10), string(partID('d', 0)): string(data.Cursor)}
	for n, v := range data.Runs {
		blob[string(partID('r', n))] = string(v)
	}
	for n, v := range data.Actions {
		blob[string(partID('a', n))] = string(v)
	}
	return t.decodePrevious(blob)
}
