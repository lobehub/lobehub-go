package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"strconv"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

//go:embed checkpoint.lua
var checkpointSource string
var advanceCheckpoint = redis.NewScript(checkpointSource)

// The business cursor is signed separately from diagnostics. No live
// grant, route credential, provider request or trace is an input to load.
type checkpointHead struct {
	Claim, Scope, Attempt                             string
	Generation, Epoch, Revision, History, Seen, Trace uint64
	Phase                                             phase
	Runs, Actions                                     int
	Started                                           int64  `json:",omitempty"`
	ActionsRoot                                       []byte `json:",omitempty"`
	Root, Delta                                       []byte
	TraceIncomplete                                   bool
	Devices                                           map[string]deviceBinding `json:",omitempty"`
}

func scopeDigest(in *v1.AcquireResponse) string {
	b, _ := json.Marshal([]string{in.OperationId, in.TurnId, in.AgentId, in.UserId, in.GetWorkspaceId(), in.TopicId, in.AssistantMessageId, in.UserMessageId, in.ViewScope, in.GetViewerUserId(), in.GetOriginActionId(), in.GetPlan().GetCauseId()})
	return fingerprint(b)
}

func (s *sharedJournal) keys(j *job, epoch uint64) []string {
	id := sum([]byte(j.Turn))
	k := s.partition(id[0]) + "turn:" + fingerprint([]byte(j.Turn)) + ":"
	return []string{k + "owner", k + strconv.FormatUint(epoch, 10)}
}
func fenceArgs(j *job, lease int64, mode string) []any {
	return []any{ownerID(j), lease, int64(checkpointTTL / time.Second), mode}
}

// Each signed root commits to every completed iteration in order. Retain
// prefix digests so binding the latest iteration's actions in a later
// append does not require hashing the entire history again.
type runRoots [][]byte

// An optimization for the first mirror of a freshly verified takeover.
// Only an unchanged prefix of iteration records is eligible. New records
// and mutable cursors always come from the local transaction.
type inheritedRuns struct {
	hash, signedHead string
	count, actions   int
	root             []byte
}

func (r *runRoots) add(key, value []byte) error {
	if len(key) != 9 || len(value) < sha256.Size {
		return errCorrupt
	}
	n := binary.BigEndian.Uint64(key[1:])
	if n > uint64(len(*r)) {
		return errCorrupt
	}
	prior := (*r)[:n]
	h := sha256.New()
	if n > 0 {
		h.Write(prior[n-1])
	}
	h.Write(key)
	h.Write(value[:sha256.Size])
	*r = append(prior, h.Sum(nil))
	return nil
}
func (r runRoots) root() []byte {
	if len(r) == 0 {
		return nil
	}
	return r[len(r)-1]
}

func (t *turn) checkpointContext() (context.Context, context.CancelFunc) {
	ctx := t.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, checkpointTimeout)
}

// Run after the local transaction and before any new effect. On an ambiguous
// Redis acknowledgement a retry repairs this exact bbolt revision. Import is
// a fresh host claim and cannot authorize an older owner or a prior policy.
func (t *turn) replicate(w *changes, repair bool) error {
	j, c := t.j, t.shared
	if j.SharedID == "" {
		return nil
	}
	if c == nil || c.deployment != j.SharedID {
		return staleLease()
	}
	mode := "advance"
	if repair {
		mode = "restore"
		t.roots = nil
		t.actionParts = nil
	}
	head := checkpointHead{
		Started: j.MirrorStarted, Claim: j.ClaimID, Scope: scopeDigest(t.input), Attempt: j.Attempt, Generation: j.Generation,
		Epoch: j.Epoch, History: j.Revision, Phase: j.Phase, TraceIncomplete: j.TraceIncomplete,
		Revision: w.head.Revision, Seen: w.head.Seen, Trace: w.head.Trace, Runs: w.head.Runs, Actions: w.head.Actions, Devices: w.head.Devices,
	}
	// Existing hashes contain a revision, a signed head, a cursor and one
	// field per iteration and redacted action. Check the count before appending.
	expected := 0
	if head.Revision > 1 {
		expected = len(t.roots) + len(t.actionParts) + 3
	}
	prior := t.inherited
	t.inherited = nil
	if prior != nil && !repair && head.Revision == 1 && prior.count > 0 && prior.count <= head.Runs && prior.actions <= head.Actions {
		mode = "adopt"
		expected = prior.count + prior.actions + 3
	}
	if len(t.actionParts) > head.Actions {
		return errCorrupt
	}
	for len(t.actionParts) < head.Actions {
		t.actionParts = append(t.actionParts, nil)
	}
	args := append(fenceArgs(j, w.head.Lease, mode), head.Revision, nil, 0, expected, head.Started, checkpointIdle.Milliseconds())
	for _, p := range w.parts {
		switch p.key[0] {
		case 'r':
			if err := t.roots.add(p.key, p.value); err != nil {
				return err
			}
			if mode == "adopt" && len(t.roots) <= prior.count {
				continue
			}
		case 'a':
			body, err := t.actionParts.project(p)
			if err != nil {
				return err
			}
			args = append(args, p.key, body)
			continue
		case 'd':
			if len(p.value) < sha256.Size {
				return errCorrupt
			}
			head.Delta = p.value[:sha256.Size]
		default:
			continue
		}
		args = append(args, p.key, p.value)
	}
	if head.Runs != len(t.roots) || len(head.Delta) == 0 {
		return errCorrupt
	}
	actionsRoot, err := t.actionParts.root()
	if err != nil {
		return err
	}
	head.ActionsRoot = actionsRoot
	head.Root = t.roots.root()
	raw, err := json.Marshal(head)
	if err != nil {
		return err
	}
	args[5] = c.signed("head", raw)
	ctx, cancel := t.checkpointContext()
	defer cancel()
	keys := c.keys(j, j.Epoch)
	args[6] = len(args)
	if len(w.diagnostics) > 0 && j.Turn == j.Operation {
		keys, args = c.backupArgs(keys, args, j.Operation, w.diagnostics)
	}
	if mode == "adopt" {
		if !bytes.Equal(t.roots[prior.count-1], prior.root) {
			// The restored records changed locally. Seed from the exact
			// encoded parts going into the fresh owner instead.
			return t.replicate(w, true)
		}
		keys = append(keys, prior.hash)
		args = append(args, prior.signedHead)
	}
	result, err := advanceCheckpoint.Run(ctx, c.db, keys, args...).Int()
	if result == 2 {
		c.missedBackups.Add(1)
	}
	if err != nil {
		return unavailable()
	}
	if result == -2 && !repair {
		if err := t.restoreMirror(w.diagnostics); err != nil {
			return err
		}
		c.repaired.Add(1)
		return nil
	}
	if result < 0 {
		return staleLease()
	}
	if !repair && result > 0 && head.Phase == running && t.snapshots != nil && t.j.TransferEpoch == 0 {
		t.offerSnapshot(head, args[5].([]byte))
	}
	if mode == "adopt" && result > 0 {
		c.adopted.Add(1)
	}
	return nil
}

func (t *turn) repairMirror() error { return t.restoreMirror(nil) }

// Both an ambiguous ACK and a store rollback can leave the mirror behind.
// Validate only the durable business segments. The current writer may
// still have new step records in hand. Never read the historical trace.
func (t *turn) restoreMirror(current []traceRecord) error {
	j := t.j
	if j.SharedID == "" {
		return nil
	}
	if j.SharedID != t.storeID() {
		return staleLease()
	}
	w := changes{diagnostics: current}
	err := t.store.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(segments).Bucket(j.key())
		if b == nil || json.Unmarshal(b.Get(manifestKey), &w.head) != nil || w.head.Claim != j.ClaimID || w.head.Revision != j.RecordRevision || w.head.Runs != len(t.state.Runs) {
			return errCorrupt
		}
		if w.head.Actions != len(t.input.GetRecovery().GetActions()) {
			return errCorrupt
		}
		for i := 0; i <= w.head.Runs+w.head.Actions; i++ {
			key := partID('r', i)
			if i > w.head.Runs {
				key = partID('a', i-w.head.Runs-1)
			} else if i == w.head.Runs {
				key = partID('d', 0)
			}
			raw := b.Get(key)
			if !validPart(key, raw) {
				return errCorrupt
			}
			w.parts = append(w.parts, part{key, bytes.Clone(raw)})
		}
		return nil
	})
	if err != nil {
		return err
	}
	return t.replicate(&w, true)
}

func decodeSharedPart(blob map[string]string, kind byte, n int, out proto.Message) (part, error) {
	k := partID(kind, n)
	p := part{k, []byte(blob[string(k)])}
	if !validPart(k, p.value) || proto.Unmarshal(p.value[sha256.Size:], out) != nil {
		return part{}, errCorrupt
	}
	return p, nil
}

func (t *turn) decodePrevious(blob map[string]string) (*checkpointHead, *v1.RecoveryDelta, error) {
	in, j := t.input, t.j
	src := in.LeaseTransfer
	data, valid := t.shared.verify("head", []byte(blob["head"]))
	var h checkpointHead
	if !valid || json.Unmarshal(data, &h) != nil || (h.Started > 0 && time.Since(time.UnixMilli(h.Started)) >= checkpointTTL) || h.Claim != src.PriorClaimId || h.Scope != scopeDigest(in) ||
		h.Generation != src.PriorGeneration || h.Epoch != src.PriorEpoch || h.History != j.Revision ||
		h.Seen < max(1, in.GetRecovery().GetLastApplied()) || h.Seen > in.AcceptedSeq || h.Trace < in.GetRecovery().GetTraceSeq() ||
		(h.Trace > 0 && in.GetPlan().GetTracePolicy() != "full") || h.Revision == 0 || strconv.FormatUint(h.Revision, 10) != blob["revision"] ||
		h.Runs < 0 || h.Runs+h.Actions+3 != len(blob) || uint64(h.Runs) > uint64(in.GetPlan().GetBudget().GetMaxRuns()) {
		return nil, nil, errCorrupt
	}
	if err := t.checkActions(&h, blob); err != nil {
		return nil, nil, err
	}
	switch h.Phase {
	case dispatched, running, parking, committing:
	default:
		return nil, nil, errCorrupt
	}
	d := new(v1.RecoveryDelta)
	p, err := decodeSharedPart(blob, 'd', 0, d)
	if err != nil || len(d.Runs) != 0 || d.HistoryRev != j.Revision || !bytes.Equal(p.value[:sha256.Size], h.Delta) {
		return nil, nil, errCorrupt
	}
	var roots runRoots
	for i := 0; i < h.Runs; i++ {
		item := new(v1.RunRecord)
		run, e := decodeSharedPart(blob, 'r', i, item)
		if e != nil || item.IterationNo != uint32(i+1) || roots.add(run.key, run.value) != nil {
			return nil, nil, errCorrupt
		}
		d.Runs = append(d.Runs, item)
	}
	if !bytes.Equal(h.Root, roots.root()) {
		return nil, nil, errCorrupt
	}
	// The worker journals its dispatch intent before sending the request.
	// After fencing the old epoch the host's last accepted attempt is final.
	// Resume only when it matches the signed, completed prefix and a distinct
	// next intent could not have passed admission. Keep its sequence consumed.
	if h.Phase == dispatched && d.NextIntent == "model" && d.DispatchSeq > 0 &&
		h.Attempt == modelAttemptID(src.PriorClaimId, d.DispatchSeq) &&
		src.LastAttemptId != "" && src.LastAttemptId != h.Attempt && len(d.Runs) > 0 {
		last := d.Runs[len(d.Runs)-1]
		if last.Response != nil && last.AttemptId == src.LastAttemptId {
			h.Phase, h.Attempt = running, src.LastAttemptId
		}
	}
	// A crash beyond the stored cursor or before the result was journaled
	// cannot be retried, even after a Redis failover to a stale replica.
	if h.Phase == dispatched || src.LastAttemptId != "" && src.LastAttemptId != h.Attempt {
		d.NextIntent = "interrupted"
		h.TraceIncomplete = true
	}
	return &h, d, nil
}

func (t *turn) importOwner() error {
	j, in, c := t.j, t.input, t.shared
	src := in.LeaseTransfer
	if src == nil {
		return nil
	}
	if c == nil || j.SharedID != c.deployment || src.CheckpointStoreId != c.deployment ||
		src.PriorEpoch == 0 || src.PriorEpoch >= j.Epoch || src.PriorGeneration == 0 || src.PriorGeneration >= j.Generation || src.PriorClaimId == "" {
		return staleLease()
	}
	ctx, cancel := t.checkpointContext()
	defer cancel()
	keys := c.keys(j, src.PriorEpoch)
	result, err := advanceCheckpoint.Run(ctx, c.db, keys, fenceArgs(j, in.GetPlan().GetLeaseUntilMs(), "freeze")...).Int()
	if err != nil {
		return unavailable()
	}
	if result < 0 {
		return staleLease()
	}
	blob, err := c.db.HGetAll(ctx, keys[1]).Result()
	if err != nil {
		return unavailable()
	}
	if in.Recovery == nil {
		in.Recovery = &v1.Recovery{LastApplied: 1}
	}
	r := in.Recovery
	j.TransferEpoch = src.PriorEpoch
	h, d, err := t.decodePrevious(blob)
	redisPrefix := err == nil
	// The old owner is already fenced by Redis and PG. A private checkpoint
	// is optional, and cannot override a valid but ambiguous dispatch.
	if err != nil && t.snapshots != nil {
		if prior, recovered, e := t.loadSnapshot(); e == nil {
			h, d, err = prior, recovered, nil
			c.snapshotsLoaded.Add(1)
		} else {
			c.snapshotMisses.Add(1)
		}
	}
	if err != nil {
		j.MissingCheckpoint = true
		j.TraceIncomplete = true
		d = &v1.RecoveryDelta{HistoryRev: j.Revision, NextIntent: "interrupted"}
	} else {
		r.LastApplied, r.TraceSeq = h.Seen, h.Trace
		if h.Phase == dispatched && src.LastAttemptId == h.Attempt {
			t.restoreDraft(d, src.PriorEpoch, h.Revision, h.Attempt)
		}
		r.NextRun = uint32(len(d.Runs) + 1)
		j.Attempt, j.TraceIncomplete = h.Attempt, h.TraceIncomplete
		t.devices = h.Devices
		if redisPrefix && h.Runs > 0 {
			t.inherited = &inheritedRuns{hash: keys[1], signedHead: blob["head"], count: h.Runs, actions: h.Actions, root: h.Root}
		}
	}
	j.TransferTrace = r.TraceSeq
	r.Checkpoint, err = wire.Marshal(d)
	if err != nil {
		return err
	}
	r.Digest = sum(r.Checkpoint)
	// Confirmation is part of the local job. Do not import a second time
	// after a restart between the new checkpoint and the host receipt.
	in.LeaseTransfer = nil
	return nil
}
