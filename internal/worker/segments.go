package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// One Redis operation advances the owner fence and cursor alongside the
// changed parts. Completed iterations are immutable once their IDs are bound.
// The signed manifest covers all prior records without re-encoding history.
type manifest struct {
	Claim                                     string
	Epoch                                     uint64
	Base, Plan, Cursor, RunsRoot, ActionsRoot []byte
	Revision, Seen, Trace                     uint64
	Runs, Actions, PrivateFrom                int
	Lease                                     int64
	Devices                                   map[string]deviceBinding `json:",omitempty"`
}
type part struct{ key, value []byte }
type changes struct {
	plan  []byte
	head  manifest
	parts []part
}
type progress struct {
	plan            *v1.Plan
	runs, actionIDs int
	dirty           map[int]bool
	rebased         bool // the history changed since the last checkpoint
	base, planHash  []byte
	roots           runRoots
	actions         [][]byte
}

func (p *progress) changed(i int) {
	if p.dirty == nil {
		p.dirty = map[int]bool{}
	}
	p.dirty[i] = true
}
func (p *progress) track(t *turn) {
	p.plan, p.rebased = t.input.Plan, false
	p.runs = len(t.state.Runs)
	if p.runs > 0 {
		p.actionIDs = len(t.state.Runs[p.runs-1].ActionIds)
	}
	clear(p.dirty)
}
func partID(kind byte, i int) []byte { return binary.BigEndian.AppendUint64([]byte{kind}, uint64(i)) }

func (w *changes) add(kind byte, i int, m proto.Message) error {
	key := partID(kind, i)
	raw, err := wire.MarshalAppend(make([]byte, sha256.Size), m)
	if err != nil {
		return err
	}
	h := sha256.New()
	h.Write(key)
	h.Write(raw[sha256.Size:])
	h.Sum(raw[:0])
	w.parts = append(w.parts, part{key, raw})
	return nil
}

func (t *turn) changes() (*changes, error) {
	in, d, j, p := t.input, t.state, t.j, &t.saved
	r := in.Recovery
	w := &changes{head: manifest{Claim: j.ClaimID, Revision: j.RecordRevision + 1, Seen: j.Seen, Trace: j.TraceSeq, Runs: len(d.Runs), Actions: len(r.Actions), PrivateFrom: t.privateFrom, Lease: in.Plan.LeaseUntilMs}}
	w.head.Devices = t.devices
	w.head.Epoch = j.Epoch
	if j.RecordRevision == 0 || p.rebased {
		// The input history only changes when the host has compacted it.
		plan, role := in.Plan, in.SystemRole
		in.Plan, in.Recovery, in.SystemRole = nil, nil, ""
		err := w.add('b', 0, in)
		in.Plan, in.Recovery, in.SystemRole = plan, r, role
		if err != nil {
			return nil, err
		}
	}
	if p.plan != in.Plan || j.RecordRevision == 0 {
		var err error
		w.plan, err = wire.Marshal(in.Plan)
		if err != nil {
			return nil, err
		}
		if err := w.add('p', 0, &v1.AcquireResponse{Plan: in.Plan, SystemRole: in.SystemRole}); err != nil {
			return nil, err
		}
	}
	// A completed record can acquire its action IDs exactly once. Earlier
	// records are immutable even when a delayed action receives a new version.
	first := p.runs
	if first > 0 && len(d.Runs[first-1].ActionIds) != p.actionIDs {
		first--
	}
	for i := first; i < len(d.Runs); i++ {
		if err := w.add('r', i, d.Runs[i]); err != nil {
			return nil, err
		}
	}
	if j.RecordRevision == 0 {
		for i := range r.Actions {
			p.changed(i)
		}
	}
	for i := range p.dirty {
		if err := w.add('a', i, r.Actions[i]); err != nil {
			return nil, err
		}
	}
	runs := d.Runs
	d.Runs = nil
	err := w.add('d', 0, d)
	d.Runs = runs
	if err != nil {
		return nil, err
	}
	if err := p.bind(w); err != nil {
		return nil, err
	}
	return w, nil
}

func (p *progress) bind(w *changes) error {
	for len(p.actions) < w.head.Actions {
		p.actions = append(p.actions, nil)
	}
	for _, part := range w.parts {
		digest := part.value[:sha256.Size:sha256.Size]
		switch part.key[0] {
		case 'b':
			p.base = bytes.Clone(digest)
		case 'p':
			p.planHash = bytes.Clone(digest)
		case 'd':
			w.head.Cursor = digest
		case 'r':
			if err := p.roots.add(part.key, part.value); err != nil {
				return err
			}
		case 'a':
			index := binary.BigEndian.Uint64(part.key[1:])
			if index >= uint64(len(p.actions)) {
				return errCorrupt
			}
			p.actions[index] = bytes.Clone(digest)
		}
	}
	if len(p.base) != sha256.Size || len(p.planHash) != sha256.Size || len(p.roots) != w.head.Runs || len(p.actions) != w.head.Actions {
		return errCorrupt
	}
	h := sha256.New()
	for _, digest := range p.actions {
		if len(digest) != sha256.Size {
			return errCorrupt
		}
		h.Write(digest)
	}
	w.head.Base, w.head.Plan, w.head.ActionsRoot, w.head.RunsRoot = p.base, p.planHash, h.Sum(nil), p.roots.root()
	return nil
}

func validPart(key, raw []byte) bool {
	if len(raw) < sha256.Size {
		return false
	}
	h := sha256.New()
	h.Write(key)
	h.Write(raw[sha256.Size:])
	return bytes.Equal(h.Sum(nil), raw[:sha256.Size])
}

func (w *changes) read(blob map[string]string, k byte, i int, m proto.Message) error {
	key := partID(k, i)
	raw := []byte(blob[string(key)])
	if !validPart(key, raw) || proto.Unmarshal(raw[sha256.Size:], m) != nil {
		return errCorrupt
	}
	w.parts = append(w.parts, part{key, raw})
	return nil
}

func (t *turn) reload() error {
	j := t.j
	key := t.store.keys(j.Turn)[2]
	ctx, cancel := context.WithTimeout(context.Background(), checkpointTimeout)
	defer cancel()
	blob, err := t.store.db.HGetAll(ctx, key).Result()
	if err != nil {
		return unavailable()
	}
	headRaw, ok := t.shared.verify(key, []byte(blob["head"]))
	var head manifest
	if !ok || json.Unmarshal(headRaw, &head) != nil || head.Revision == 0 || head.Revision != j.RecordRevision ||
		head.Claim != j.priorClaim || head.Epoch != j.priorEpoch || head.Seen != j.Seen || head.Trace != j.TraceSeq ||
		head.Actions < 0 || head.Runs < 0 || head.Actions > len(blob) || head.Runs > len(blob) || len(blob) != 4+head.Actions+head.Runs {
		return errCorrupt
	}
	w := &changes{head: manifest{Actions: head.Actions, Runs: head.Runs}}
	in, p, d := new(v1.AcquireResponse), new(v1.AcquireResponse), new(v1.RecoveryDelta)
	if w.read(blob, 'b', 0, in) != nil || w.read(blob, 'p', 0, p) != nil || p.Plan == nil || w.read(blob, 'd', 0, d) != nil ||
		in.TurnId != j.Turn || in.OperationId != j.Operation || in.UserId != j.User || p.Plan.Generation != j.Generation ||
		in.HistoryRev == 0 || in.HistoryRev > j.Revision || d.HistoryRev != j.Revision || len(d.Runs) > 0 {
		return errCorrupt
	}
	in.Epoch, in.AcceptedSeq, in.Plan, in.SystemRole, in.HistoryRev = j.Epoch, head.Seen, p.Plan, p.SystemRole, j.Revision
	in.Plan.LeaseUntilMs = head.Lease
	r := &v1.Recovery{TraceSeq: head.Trace, LastApplied: head.Seen, NextRun: uint32(head.Runs + 1), CauseId: in.Plan.CauseId}
	in.Recovery = r
	for i := 0; i < head.Runs; i++ {
		item := new(v1.RunRecord)
		if w.read(blob, 'r', i, item) != nil || item.IterationNo != uint32(i+1) {
			return errCorrupt
		}
		d.Runs = append(d.Runs, item)
	}
	for i := 0; i < head.Actions; i++ {
		item := new(v1.Action)
		if w.read(blob, 'a', i, item) != nil || item.GetProposal().GetCall() == nil {
			return errCorrupt
		}
		r.Actions = append(r.Actions, item)
	}
	if t.saved.bind(w) != nil || !bytes.Equal(w.head.ActionsRoot, head.ActionsRoot) || !bytes.Equal(w.head.RunsRoot, head.RunsRoot) ||
		!bytes.Equal(w.head.Base, head.Base) || !bytes.Equal(w.head.Plan, head.Plan) || !bytes.Equal(w.head.Cursor, head.Cursor) {
		return errCorrupt
	}
	t.state, t.input, t.devices, t.privateFrom = d, in, head.Devices, head.PrivateFrom
	t.saved.track(t)
	return nil
}

// Each signed root commits to every completed iteration in order. Retain
// prefix digests so binding the latest iteration's actions in a later
// append does not require hashing the entire history again.
type runRoots [][]byte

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
