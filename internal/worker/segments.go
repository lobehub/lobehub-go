package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// One bbolt transaction advances the dispatch fence, new iteration records,
// changed action versions, input cursor and diagnostic outbox. Only an
// explicit handoff serializes a full portable recovery checkpoint.
var (
	segments      = []byte("segments.v1")
	manifestKey   = []byte("head")
	errCorrupt    = errors.New("inconsistent local checkpoint")
	errSuperseded = errors.New("superseded journal owner")
)

type manifest struct {
	Claim                      string
	Revision, Seen, Trace      uint64
	Runs, Actions, PrivateFrom int
	Lease                      int64
	Devices                    map[string]deviceBinding `json:",omitempty"`
}
type part struct{ key, value []byte }
type changes struct {
	diagnostics []traceRecord
	head        manifest
	parts       []part
}
type progress struct {
	plan            *v1.Plan
	runs, actionIDs int
	dirty           map[int]bool
}

func (p *progress) changed(i int) {
	if p.dirty == nil {
		p.dirty = map[int]bool{}
	}
	p.dirty[i] = true
}
func (p *progress) track(t *turn) {
	p.plan = t.input.Plan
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
	if j.RecordRevision == 0 {
		// Static input history is immutable for the lifetime of this lease.
		plan, role := in.Plan, in.SystemRole
		in.Plan, in.Recovery, in.SystemRole = nil, nil, ""
		err := w.add('b', 0, in)
		in.Plan, in.Recovery, in.SystemRole = plan, r, role
		if err != nil {
			return nil, err
		}
	}
	if p.plan != in.Plan || j.RecordRevision == 0 {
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
	return w, nil
}

func putSegments(tx *bolt.Tx, j *job) error {
	root := tx.Bucket(segments)
	key := j.key()
	if j.Phase == notifying && j.RecordRevision != 0 {
		if err := root.DeleteBucket(key); err != nil {
			return err
		}
		j.RecordRevision = 0
		return nil
	}
	w := j.writes
	if w == nil {
		return nil
	}
	bucket, err := root.CreateBucketIfNotExists(key)
	if err != nil {
		return err
	}
	if prior := bucket.Get(manifestKey); prior != nil {
		var old manifest
		if json.Unmarshal(prior, &old) != nil {
			return errCorrupt
		}
		if old.Claim != j.ClaimID || old.Revision != j.RecordRevision {
			return errSuperseded
		}
	} else if j.RecordRevision != 0 {
		return errCorrupt
	}
	if w.head.Revision != j.RecordRevision+1 || w.head.Claim != j.ClaimID {
		return errSuperseded
	}
	for _, v := range w.parts {
		if err := bucket.Put(v.key, v.value); err != nil {
			return err
		}
	}
	meta, err := json.Marshal(w.head)
	if err != nil {
		return err
	}
	if err = bucket.Put(manifestKey, meta); err != nil {
		return err
	}
	j.RecordRevision = w.head.Revision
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

func readPart(b *bolt.Bucket, k byte, i int, m proto.Message) error {
	key := partID(k, i)
	raw := b.Get(key)
	if !validPart(key, raw) || proto.Unmarshal(raw[sha256.Size:], m) != nil {
		return errCorrupt
	}
	return nil
}

func (t *turn) reload() error {
	j := t.j
	if j.RecordRevision == 0 {
		// Accept an existing, unsegmented job on an in-place upgrade.
		return proto.Unmarshal(j.Resume, t.input)
	}
	err := t.store.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(segments).Bucket(j.key())
		var head manifest
		if b == nil || json.Unmarshal(b.Get(manifestKey), &head) != nil || head.Claim != j.ClaimID || head.Revision != j.RecordRevision || head.Runs < 0 || head.Actions < 0 {
			return errCorrupt
		}
		in := t.input
		var p v1.AcquireResponse
		t.state = new(v1.RecoveryDelta)
		if readPart(b, 'b', 0, in) != nil || readPart(b, 'p', 0, &p) != nil || p.Plan == nil || readPart(b, 'd', 0, t.state) != nil || in.TurnId != j.Turn || in.Epoch != j.Epoch || in.HistoryRev != j.Revision || t.state.HistoryRev != j.Revision {
			return errCorrupt
		}
		t.privateFrom = head.PrivateFrom
		t.devices = head.Devices
		in.AcceptedSeq, in.Plan, in.SystemRole = head.Seen, p.Plan, p.SystemRole
		in.Plan.LeaseUntilMs = head.Lease
		r := &v1.Recovery{TraceSeq: head.Trace, LastApplied: head.Seen, NextRun: uint32(head.Runs + 1), CauseId: in.Plan.CauseId}
		in.Recovery = r
		for i := 0; i < head.Runs; i++ {
			item := new(v1.RunRecord)
			if readPart(b, 'r', i, item) != nil || item.IterationNo != uint32(i+1) {
				return errCorrupt
			}
			t.state.Runs = append(t.state.Runs, item)
		}
		for i := 0; i < head.Actions; i++ {
			item := new(v1.Action)
			if readPart(b, 'a', i, item) != nil || item.GetProposal().GetCall() == nil {
				return errCorrupt
			}
			r.Actions = append(r.Actions, item)
		}
		return nil
	})
	if err == nil {
		t.saved.track(t)
	}
	return err
}
