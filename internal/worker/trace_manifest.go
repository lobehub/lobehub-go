package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Format 2 is also read by the host's TraceManifest and DC. A revision
// rewrites only the leaves it touched, one page of old roots, and the new
// root. Redis publishes the returned reference in a separate owner CAS.
const (
	traceLeafWidth      = 32
	traceDirectoryWidth = 128
	traceSegmentBytes   = 8 << 20
	traceDirectoryBytes = 32 << 20
	traceMaxStep        = 1<<31 - 1
)

var traceDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type traceHashes map[uint64]string
type traceLeaf map[uint64]traceEntry

type traceHeader struct {
	Operation  string  `json:"operationId"`
	Deployment string  `json:"deploymentId"`
	Epoch      uint64  `json:"epoch"`
	Expires    string  `json:"expiresAt"`
	Revision   uint64  `json:"revision"`
	State      string  `json:"state"`
	Cause      *string `json:"cause"`
	Covered    uint64  `json:"coveredSeq"`
	Received   uint64  `json:"receivedSeq"`
	Expected   *uint64 `json:"expectedSeq"`
	Missing    *string `json:"missingReason"`
	RetryAt    *string `json:"retryAt"`
	Export     *string `json:"exportKey"`
}
type traceCompletion struct {
	Seq    uint64            `json:"seq"`
	Events []json.RawMessage `json:"events"`
}
type traceManifest struct {
	Format       int              `json:"format"`
	AttemptPages traceHashes      `json:"attemptPages,omitempty"`
	AttemptCount uint64           `json:"attemptCount,omitempty"`
	Archive      traceHeader      `json:"archive"`
	Pages        traceHashes      `json:"pages"`
	Links        traceHashes      `json:"links"`
	Versions     traceHashes      `json:"versions"`
	Completion   *traceCompletion `json:"completion,omitempty"`
}
type traceEntry struct {
	Operation string          `json:"operationId"`
	Epoch     uint64          `json:"epoch"`
	Seq       uint64          `json:"seq"`
	Iteration uint32          `json:"iterationNo"`
	StepType  string          `json:"stepType"`
	Action    *string         `json:"actionId"`
	Attempt   *string         `json:"attemptId"`
	Started   string          `json:"startedAt"`
	Completed string          `json:"completedAt"`
	Key       string          `json:"objectKey"`
	Offset    int             `json:"objectOffset"`
	Size      int             `json:"sizeBytes"`
	Digest    string          `json:"digest"`
	Pool      *tracePoolIndex `json:"poolIndex"`
}
type traceWriter struct {
	ctx     context.Context
	objects traceArchive
	root    string
	doc     traceManifest
	enc     *zstd.Encoder
	dec     *zstd.Decoder
	dirty   map[uint64]traceLeaf
}

func tracePageStart(seq, width uint64) uint64 { return (seq-1)/width*width + 1 }
func traceDate(ms int64) string               { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z") }
func traceOptional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
func traceString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (w *traceWriter) putVerified(key string, compressed []byte) error {
	if int64(len(compressed)) > traceObjectLimit(key) {
		return errTraceObjectInvalid
	}
	if err := w.objects.Put(w.ctx, key, compressed); err != nil {
		return err
	}
	if traceStorageVerified(w.objects) {
		return nil
	}
	// A backend without checksum support must verify its own round-trip.
	stored, err := w.objects.Get(w.ctx, key)
	if err != nil {
		return err
	}
	if !bytes.Equal(stored, compressed) {
		return errTraceObjectCorrupt
	}
	return nil
}
func (w *traceWriter) get(key, digest string, limit int) ([]byte, error) {
	if !traceDigestPattern.MatchString(digest) || !strings.HasPrefix(key, w.root) || traceObjectLimit(key) == 0 {
		return nil, errTraceObjectCorrupt
	}
	compressed, err := w.objects.Get(w.ctx, key)
	if err != nil {
		return nil, err
	}
	if int64(len(compressed)) > traceObjectLimit(key) {
		return nil, errTraceObjectCorrupt
	}
	raw, err := w.dec.DecodeAll(compressed, nil)
	if err != nil || len(raw) > limit || fingerprint(raw) != digest {
		return nil, errTraceObjectCorrupt
	}
	return raw, nil
}
func (w *traceWriter) directory(ref string) string { return w.root + "directory-" + ref + ".json.zst" }
func (w *traceWriter) readDirectory(ref string, into any) error {
	raw, err := w.get(w.directory(ref), ref, traceDirectoryBytes)
	if err != nil {
		return err
	}
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, into) != nil {
		return errTraceObjectCorrupt
	}
	return nil
}
func (w *traceWriter) writeDirectory(data any) (string, error) {
	raw, err := json.Marshal(data)
	if err != nil || len(raw) > traceDirectoryBytes {
		return "", errTraceObjectInvalid
	}
	ref := fingerprint(raw)
	return ref, w.putVerified(w.directory(ref), w.enc.EncodeAll(raw, nil))
}
func (w *traceWriter) leaf(n uint64) (traceLeaf, error) {
	base := tracePageStart(n, traceLeafWidth)
	if leaf := w.dirty[base]; leaf != nil {
		return leaf, nil
	}
	leaf := traceLeaf{}
	if ref, ok := w.doc.Pages[base]; ok {
		if err := w.readDirectory(ref, &leaf); err != nil {
			return nil, err
		}
		for seq, e := range leaf {
			if seq < base || seq >= base+traceLeafWidth || seq != e.Seq || e.Operation != w.doc.Archive.Operation || e.Offset < 0 || e.Size <= 0 || e.Size > traceSegmentBytes || e.Offset > traceSegmentBytes-e.Size ||
				!traceDigestPattern.MatchString(e.Digest) || !strings.HasPrefix(e.Key, w.root) || !strings.HasSuffix(e.Key, ".zst") || !traceDigestPattern.MatchString(strings.TrimSuffix(strings.TrimPrefix(e.Key, w.root), ".zst")) {
				return nil, errTraceObjectCorrupt
			}
		}
	}
	return leaf, nil
}

func (w *traceWriter) open(u archiveUpdate) error {
	if !traceObjectScope.MatchString(u.Root) || u.Deployment == "" || u.Operation == "" || !strings.HasSuffix(u.Root, "/"+fingerprint([]byte(u.Operation))+"/") ||
		u.ExpiresAtMs <= 0 || u.ExpiresAtMs > 253402300799999 || u.Epoch == 0 || u.Epoch > maxSequence {
		return errTraceObjectInvalid
	}
	p := u.Previous
	if p == nil {
		w.doc = traceManifest{Format: 2, Pages: traceHashes{}, Links: traceHashes{}, Versions: traceHashes{},
			Archive: traceHeader{Operation: u.Operation, Deployment: u.Deployment, Epoch: u.Epoch, Expires: traceDate(u.ExpiresAtMs), State: "recording"}}
		return nil
	}
	if p.Root != u.Root || p.OperationId != u.Operation || p.ExpiresAtMs != u.ExpiresAtMs || p.Revision == 0 || p.Revision >= maxSequence || p.Version != p.Ref {
		return errTraceObjectConflict
	}
	if err := w.readDirectory(p.Ref, &w.doc); err != nil {
		return err
	}
	h := &w.doc.Archive
	if w.doc.Format != 2 || w.doc.Pages == nil || w.doc.Links == nil || w.doc.Versions == nil ||
		h.Revision != p.Revision || h.State != p.State || h.Expires != traceDate(u.ExpiresAtMs) || h.Deployment != u.Deployment ||
		h.Operation != u.Operation || h.Received != p.AcceptedSeq || h.Covered != p.CoveredSeq || w.doc.AttemptCount > h.Covered || h.Covered > h.Received || h.Received > traceMaxStep ||
		h.Expected != nil && *h.Expected != p.ExpectedSeq || h.Expected == nil && p.ExpectedSeq != 0 {
		return errTraceObjectCorrupt
	}
	if h.Epoch > u.Epoch {
		return errTraceObjectConflict
	}
	h.Epoch = u.Epoch
	return nil
}

func checkedTraceEntry(s *v1.TraceStep, op string, epoch uint64) (traceEntry, error) {
	var step struct {
		Index    *uint64       `json:"stepIndex"`
		Type     string        `json:"stepType"`
		Start    *int64        `json:"startedAt"`
		End      *int64        `json:"completedAt"`
		Duration *float64      `json:"executionTimeMs"`
		Cost     *float64      `json:"totalCost"`
		Tokens   *uint64       `json:"totalTokens"`
		Context  *traceContext `json:"contextEngine"`
		Loop     struct {
			Schema    string `json:"schema"`
			Iteration uint32 `json:"iterationNo"`
			Action    string `json:"actionId"`
			Attempt   string `json:"attemptId"`
		} `json:"loop"`
	}
	if s == nil || s.Seq == 0 || s.Seq > traceMaxStep || s.IterationNo == 0 || s.StartMs < 0 || s.EndMs < s.StartMs || s.EndMs > 253402300799999 ||
		(s.Type != "call_llm" && s.Type != "call_tool") || len(s.Payload) == 0 || len(s.Payload) > traceSegmentBytes ||
		!bytes.Equal(sum(s.Payload), s.Digest) || !utf8.Valid(s.Payload) || !traceSafe(s.Payload) || json.Unmarshal(s.Payload, &step) != nil ||
		step.Index == nil || *step.Index != s.Seq-1 || step.Type != s.Type || step.Start == nil || *step.Start != s.StartMs || step.End == nil || *step.End != s.EndMs ||
		step.Duration == nil || *step.Duration < 0 || step.Cost == nil || *step.Cost < 0 || step.Tokens == nil ||
		step.Loop.Schema != traceSchema || step.Loop.Iteration != s.IterationNo || step.Loop.Action != s.ActionId || step.Loop.Attempt != s.AttemptId {
		return traceEntry{}, errUnsafeTrace
	}
	idx, err := indexTraceContext(step.Context)
	if err != nil {
		return traceEntry{}, err
	}
	return traceEntry{Operation: op, Epoch: epoch, Seq: s.Seq, Iteration: s.IterationNo, StepType: s.Type,
		Action: traceOptional(s.ActionId), Attempt: traceOptional(s.AttemptId), Started: traceDate(s.StartMs), Completed: traceDate(s.EndMs),
		Digest: fingerprint(s.Payload), Size: len(s.Payload), Pool: idx}, nil
}

func (w *traceWriter) appendBatches(batches []*v1.TraceBatch) error {
	h := &w.doc.Archive
	var entries []traceEntry
	var plain []byte
	flush := func() error {
		if len(entries) == 0 {
			return nil
		}
		key := w.root + fingerprint(plain) + ".zst"
		if err := w.putVerified(key, w.enc.EncodeAll(plain, nil)); err != nil {
			return err
		}
		for _, e := range entries {
			e.Key = key
			w.dirty[tracePageStart(e.Seq, traceLeafWidth)][e.Seq] = e
		}
		entries = entries[:0]
		plain = plain[:0]
		return nil
	}
	var last uint64
	for _, b := range batches {
		if b == nil || b.OperationId != h.Operation || b.TurnId != h.Operation || b.Epoch == 0 || b.Epoch > h.Epoch || b.Schema != traceSchema ||
			b.BatchId == "" || len(b.BatchId) > 192 || len(b.Steps) == 0 || len(b.Steps) > traceBatchSteps {
			return errUnsafeTrace
		}
		for _, s := range b.Steps {
			if err := w.ctx.Err(); err != nil {
				return err
			}
			e, err := checkedTraceEntry(s, h.Operation, b.Epoch)
			if err != nil {
				return err
			}
			if e.Seq <= last || h.Expected != nil && e.Seq > *h.Expected {
				return errTraceObjectConflict
			}
			last = e.Seq
			leaf, err := w.leaf(e.Seq)
			if err != nil {
				return err
			}
			if e.Seq <= h.Received {
				if prior, ok := leaf[e.Seq]; !ok || prior.Digest != e.Digest {
					return errTraceObjectConflict
				}
				continue
			}
			if len(entries) >= traceBatchSteps || len(plain)+len(s.Payload) > traceBatchBytes {
				if err = flush(); err != nil {
					return err
				}
			}
			w.dirty[tracePageStart(e.Seq, traceLeafWidth)] = leaf
			e.Offset = len(plain)
			entries = append(entries, e)
			plain = append(plain, s.Payload...)
			h.Received = e.Seq
			if e.Seq == h.Covered+1 {
				h.Covered = e.Seq
			}
		}
	}
	return flush()
}

func (w *traceWriter) saveChanges(previous *v1.TracePublication) error {
	if previous != nil {
		base := tracePageStart(previous.Revision, traceDirectoryWidth)
		old := traceHashes{}
		if ref, ok := w.doc.Versions[base]; ok {
			if err := w.readDirectory(ref, &old); err != nil {
				return err
			}
		}
		old[previous.Revision] = previous.Ref
		ref, err := w.writeDirectory(old)
		if err != nil {
			return err
		}
		w.doc.Versions[base] = ref
	}
	for base, leaf := range w.dirty {
		ref, err := w.writeDirectory(leaf)
		if err != nil {
			return err
		}
		w.doc.Pages[base] = ref
		delete(w.dirty, base)
	}
	return nil
}

func (w *traceWriter) attach(u archiveUpdate) error {
	h := &w.doc.Archive
	if h.Covered < h.Received {
		h.Missing = traceOptional("accepted trace steps missing")
	}
	if u.Loss {
		h.Missing = traceOptional("producer: incomplete")
	}
	if seal := u.Seal; seal != nil {
		if seal.OperationId != h.Operation || seal.TurnId != h.Operation || seal.Status == "" || seal.Epoch == 0 || seal.Epoch > h.Epoch ||
			seal.ExpectedSeq > traceMaxStep || seal.ExpectedSeq < h.Received || h.Expected != nil && (*h.Expected != seal.ExpectedSeq || traceString(h.Cause) != seal.Status) {
			return errTraceObjectConflict
		}
		h.Expected = &seal.ExpectedSeq
		h.Cause = traceOptional(seal.Status)
		if seal.Incomplete || seal.ExpectedSeq == 0 {
			h.Missing = traceOptional("producer: incomplete")
		}
	}
	if len(u.Signals) > 0 {
		var events []json.RawMessage
		if h.Expected == nil || !traceSafe(u.Signals) || json.Unmarshal(u.Signals, &events) != nil || events == nil {
			return errUnsafeTrace
		}
		if len(events) > 0 {
			c := &traceCompletion{Seq: *h.Expected, Events: events}
			if prior := w.doc.Completion; prior != nil {
				a, _ := json.Marshal(prior)
				b, _ := json.Marshal(c)
				if !bytes.Equal(a, b) {
					return errTraceObjectConflict
				}
			}
			w.doc.Completion = c
		}
	}
	switch {
	case h.Missing != nil:
		h.State = "incomplete"
	case h.Expected == nil:
		h.State = "recording"
	case *h.Expected != h.Covered:
		h.State = "pending"
	default:
		h.State = "ready"
	}
	return nil
}

func writeTraceRevision(ctx context.Context, objects traceArchive, u archiveUpdate) (*v1.TracePublication, error) {
	if objects == nil {
		return nil, errTraceObjectUnavailable
	}
	w := traceWriter{ctx: ctx, objects: objects, root: u.Root, dirty: map[uint64]traceLeaf{}}
	var err error
	w.enc, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	defer w.enc.Close()
	w.dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(traceDirectoryBytes))
	if err != nil {
		return nil, err
	}
	defer w.dec.Close()
	if err = w.open(u); err != nil {
		return nil, err
	}
	if err = w.appendBatches(u.Batches); err != nil {
		return nil, err
	}
	if err = w.appendTimings(u); err != nil {
		return nil, err
	}
	if err = w.attach(u); err != nil {
		return nil, err
	}
	h := &w.doc.Archive
	if err = w.saveChanges(u.Previous); err != nil {
		return nil, err
	}
	h.Revision++
	h.Export = nil
	// A Park can follow a successful upload of the final non-terminal
	// batch. Even with no new steps, expose a fresh, explicitly waiting
	// snapshot. Routine uploads after resume only publish directory deltas.
	if h.State == "ready" || u.Parked && h.State == "recording" && h.Covered > 0 {
		// The host can derive the initial terminal object even if its first
		// publication is revision N. Parked and later signal snapshots must
		// not compete with that immutable key.
		key := w.root + "snapshot.json.zst"
		if h.State != "ready" || u.Previous.GetState() == "ready" {
			key = fmt.Sprintf("%ssnapshot-%d.json.zst", w.root, h.Revision)
		}
		if err = w.writeSnapshot(key, u.Summary); errors.Is(err, errTraceContext) || errors.Is(err, errTraceSnapshotTooLarge) {
			h.State = "incomplete"
			h.Missing = traceOptional(err.Error())
		} else if err != nil {
			return nil, err
		} else {
			h.Export = &key
		}
	}
	ref, err := w.writeDirectory(w.doc)
	if err != nil {
		return nil, err
	}
	return &v1.TracePublication{OperationId: h.Operation, Root: w.root, Ref: ref, Version: ref, Revision: h.Revision, State: h.State,
		CoveredSeq: h.Covered, AcceptedSeq: h.Received, ExpectedSeq: traceExpected(h.Expected), ExpiresAtMs: u.ExpiresAtMs,
		ExportKey: traceString(h.Export), Reason: traceString(h.Missing)}, nil
}

func traceExpected(n *uint64) uint64 {
	if n == nil {
		return 0
	}
	return *n
}
