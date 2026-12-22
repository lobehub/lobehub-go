package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type recordingStore struct {
	testTraceArchive
	reads, writes []string
	corrupt       bool
}

func manifestFixture() (*recordingStore, archiveUpdate) {
	a := &recordingStore{testTraceArchive: testTraceArchive{objects: map[string][]byte{}}}
	return a, archiveUpdate{Operation: "op-compat", Root: traceRoot("", "test-user", "op-compat"),
		Epoch: 2, Deployment: "compat", ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
		Summary: json.RawMessage(`{"operationId":"op-compat","userId":"test-user","traceId":"op-compat","startedAt":1,"completedAt":90000,"completionReason":"done","totalCost":0.34,"totalTokens":5000}`)}
}
func (a *recordingStore) Put(ctx context.Context, k string, b []byte) error {
	a.writes = append(a.writes, k)
	return a.testTraceArchive.Put(ctx, k, b)
}
func (a *recordingStore) Get(ctx context.Context, k string) ([]byte, error) {
	a.reads = append(a.reads, k)
	b, err := a.testTraceArchive.Get(ctx, k)
	if a.corrupt && len(b) > 0 {
		b[len(b)-1] ^= 1
	}
	return b, err
}
func (a *recordingStore) decode(t *testing.T, key string, target any) []byte {
	t.Helper()
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	b, err := dec.DecodeAll(a.objects[key], nil)
	if err != nil || len(b) == 0 {
		t.Fatal("not readable", key, err)
	}
	if target != nil {
		if err = json.Unmarshal(b, target); err != nil {
			t.Fatal("bad json", err)
		}
	}
	return b
}
func (a *recordingStore) manifest(t *testing.T, p *v1.TracePublication) traceManifest {
	t.Helper()
	var m traceManifest
	raw := a.decode(t, p.Root+"directory-"+p.Ref+".json.zst", &m)
	if m.Format != 2 || m.Archive.Revision != p.Revision || m.Archive.State != p.State || m.Archive.Operation != p.OperationId || fingerprint(raw) != p.Ref || p.Ref != p.Version {
		t.Fatal("directory mismatch", p)
	}
	return m
}

func traceFixtureBatch(t *testing.T, u archiveUpdate, i int, ce map[string]any) *v1.TraceBatch {
	t.Helper()
	timestamp := int64(100 * i)
	attempt := fmt.Sprint("a-", i)
	fields := map[string]any{"stepIndex": i - 1, "stepType": "call_llm", "completedAt": timestamp + 1, "startedAt": timestamp, "executionTimeMs": 1, "totalTokens": 0, "totalCost": 0,
		"context": map[string]any{"phase": "call_llm", "payload": map[string]string{"model": "fixture"}},
		"loop":    map[string]any{"schema": traceSchema, "iterationNo": i, "attemptId": attempt}}
	if ce != nil {
		fields["contextEngine"] = ce
	}
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	step := &v1.TraceStep{Seq: uint64(i), IterationNo: uint32(i), AttemptId: attempt, Type: "call_llm", StartMs: timestamp, EndMs: timestamp + 1, Payload: body, Digest: sum(body)}
	return &v1.TraceBatch{OperationId: u.Operation, TurnId: u.Operation, Epoch: u.Epoch, BatchId: attempt, Steps: []*v1.TraceStep{step}, Schema: traceSchema}
}
func fixtureSeal(u archiveUpdate, n uint64) *v1.TraceSeal {
	return &v1.TraceSeal{OperationId: u.Operation, TurnId: u.Operation, Epoch: u.Epoch, Status: "done", ExpectedSeq: n}
}

func writeFixture(t *testing.T, a traceArchive, u archiveUpdate) *v1.TracePublication {
	t.Helper()
	p, err := writeTraceRevision(t.Context(), a, u)
	if err != nil {
		t.Fatal(err)
	}
	if p.Revision != u.Previous.GetRevision()+1 || p.Root != u.Root || p.ExpiresAtMs != u.ExpiresAtMs {
		t.Fatal("bad publication", p)
	}
	return p
}

func TestTraceManifestAppendAndRetry(t *testing.T) {
	a, u := manifestFixture()
	for n := 1; n <= 64; n++ {
		u.Batches = append(u.Batches, traceFixtureBatch(t, u, n, nil))
	}
	first := writeFixture(t, a, u)
	if first.State != "recording" || first.CoveredSeq != 64 || first.AcceptedSeq != 64 || first.ExpectedSeq != 0 || first.ExportKey != "" {
		t.Fatal(first)
	}
	if len(a.writes) != 4 {
		t.Fatal("wanted one segment, two leaves and one root", a.writes)
	}
	original := a.manifest(t, first)
	if repeated := writeFixture(t, a, u); !proto.Equal(repeated, first) || len(a.objects) != 4 {
		t.Fatal("changed retry", repeated)
	}
	a.reads, a.writes = nil, nil
	u.Previous = first
	u.Epoch++
	u.Batches = []*v1.TraceBatch{traceFixtureBatch(t, u, 65, nil)}
	second := writeFixture(t, a, u)
	doc := a.manifest(t, second)
	if doc.Archive.Epoch != u.Epoch || len(doc.Pages) != 3 || doc.Pages[1] != original.Pages[1] || doc.Pages[33] != original.Pages[33] || len(a.writes) != 4 {
		t.Fatal("replaced an immutable prefix")
	}
	for _, k := range a.reads {
		if strings.Contains(k, original.Pages[1]) || strings.Contains(k, original.Pages[33]) {
			t.Fatal("read a previous step page while appending")
		}
	}
	var versions traceHashes
	a.decode(t, u.Root+"directory-"+doc.Versions[1]+".json.zst", &versions)
	if versions[1] != first.Ref {
		t.Fatal("wrong frozen version")
	}
	u.Batches = nil
	u.Previous = second
	u.Seal = fixtureSeal(u, 65)
	sealed := writeFixture(t, a, u)
	if sealed.State != "ready" || sealed.ExportKey != u.Root+"snapshot.json.zst" {
		t.Fatal(sealed)
	}
	if repeated := writeFixture(t, a, u); !proto.Equal(repeated, sealed) {
		t.Fatal("non-deterministic snapshot")
	}
}

func TestTraceManifestIntegrity(t *testing.T) {
	for _, mode := range []string{"gap", "producer-loss", "bad-digest", "wrong-tenant", "stale", "mismatch", "unsafe", "unknown-ref", "lost-write", "signal-change"} {
		t.Run(mode, func(t *testing.T) {
			a, u := manifestFixture()
			u.Batches = []*v1.TraceBatch{traceFixtureBatch(t, u, 1, nil)}
			p := writeFixture(t, a, u)
			u.Previous = p
			q := traceFixtureBatch(t, u, 2, nil)
			u.Batches = []*v1.TraceBatch{q}
			u.Seal = fixtureSeal(u, 2)
			var want error
			switch mode {
			case "gap":
				u.Batches[0] = traceFixtureBatch(t, u, 3, nil)
				u.Seal = fixtureSeal(u, 3)
			case "producer-loss":
				u.Loss = true
			case "bad-digest":
				q.Steps[0].Digest[0] ^= 1
				want = errUnsafeTrace
			case "wrong-tenant":
				u.Root = traceRoot("", "another-user", u.Operation)
				want = errTraceObjectConflict
			case "stale":
				u.Epoch--
				want = errTraceObjectConflict
			case "mismatch":
				u.Batches[0] = traceFixtureBatch(t, u, 1, map[string]any{"outputRef": "x"})
				want = errTraceObjectConflict
			case "unsafe":
				u.Batches[0] = traceFixtureBatch(t, u, 2, map[string]any{"pool": map[string]any{"n": map[string]string{"access_token": "secret"}}})
				want = errUnsafeTrace
			case "unknown-ref":
				u.Batches[0] = traceFixtureBatch(t, u, 2, map[string]any{"inputRefs": map[string]any{"tools": "missing"}})
			case "lost-write":
				a.corrupt = true
				u.Previous = nil
				want = errTraceObjectCorrupt
			case "signal-change":
				u.Signals = json.RawMessage(`[{"type":"loop.signal.unknown","timestamp":1,"data":{}}]`)
				u.Previous = writeFixture(t, a, u)
				u.Batches = nil
				u.Signals = bytes.ReplaceAll(u.Signals, []byte("1"), []byte("2"))
				want = errTraceObjectConflict
			}
			got, err := writeTraceRevision(t.Context(), a, u)
			if !errors.Is(err, want) {
				t.Fatal("unexpected result", err, want)
			}
			if want != nil {
				if got != nil {
					t.Fatal("published unverified data")
				}
				return
			}
			if got.State != "incomplete" || got.ExportKey != "" || got.Reason == "" {
				t.Fatal("silent data loss", got)
			}
			if mode == "gap" && (got.CoveredSeq != 1 || got.AcceptedSeq != 3) {
				t.Fatal("incorrect contiguous coverage")
			}
		})
	}
}
func TestTraceManifestSingleOversizeStep(t *testing.T) {
	a, u := manifestFixture()
	for i := 1; i <= 3; i++ {
		var ce map[string]any
		if i == 2 {
			ce = map[string]any{"pool": map[string]any{"value": strings.Repeat("a", traceBatchBytes+100)}}
		}
		u.Batches = append(u.Batches, traceFixtureBatch(t, u, i, ce))
	}
	p := writeFixture(t, a, u)
	doc := a.manifest(t, p)
	var leaf traceLeaf
	a.decode(t, u.Root+"directory-"+doc.Pages[1]+".json.zst", &leaf)
	if len(leaf) != 3 || leaf[1].Key == leaf[2].Key || leaf[2].Key == leaf[3].Key || leaf[3].Offset != 0 {
		t.Fatal("step segmentation failed")
	}
}
