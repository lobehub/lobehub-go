package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/testredis"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// Worker behavior tests inspect the actual durable records before an
// independent uploader claims them. No in-memory queue shadows Redis.
type testTraceArchive struct {
	d *diagnostics
	sync.Mutex
	objects map[string][]byte
	fail    bool
}

func captureTrace(t *testing.T, s *Service) *testTraceArchive {
	t.Helper()
	d := s.diagnostics
	d.enabled.Store(true)
	return &testTraceArchive{d: d, objects: make(map[string][]byte)}
}
func (a *testTraceArchive) steps(t *testing.T, op string) []*v1.TraceStep {
	t.Helper()
	var out []*v1.TraceStep
	records, err := a.d.service.store.db.LRange(t.Context(), a.d.keys(op)[1], 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range records {
		v, _ = splitTraceTiming(v)
		var batch v1.TraceBatch
		if len(v) < 2 || proto.Unmarshal([]byte(v[1:]), &batch) != nil || batch.OperationId != op {
			t.Fatal("invalid spooled step")
		}
		out = append(out, batch.Steps...)
	}
	return out
}
func (a *testTraceArchive) Put(_ context.Context, k string, b []byte) error {
	a.Lock()
	defer a.Unlock()
	if a.fail {
		return errTraceObjectUnavailable
	}
	if old := a.objects[k]; old != nil && !bytes.Equal(old, b) {
		return errTraceObjectConflict
	}
	a.objects[k] = bytes.Clone(b)
	return nil
}
func (a *testTraceArchive) Get(_ context.Context, k string) ([]byte, error) {
	a.Lock()
	defer a.Unlock()
	if a.fail {
		return nil, errTraceObjectUnavailable
	}
	if b := a.objects[k]; b != nil {
		return bytes.Clone(b), nil
	}
	return nil, errors.New("missing object")
}
func (a *testTraceArchive) Delete(_ context.Context, prefix string) error {
	a.Lock()
	defer a.Unlock()
	if a.fail {
		return errTraceObjectUnavailable
	}
	for k := range a.objects {
		if strings.HasPrefix(k, prefix) {
			delete(a.objects, k)
		}
	}
	return nil
}
func traceFixture(t *testing.T) (*Service, *testTraceArchive) {
	t.Helper()
	deployment := "test-" + newID()
	endpoint := testredis.URL(t)
	db, err := durable.Open(endpoint, deployment, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := &Service{cfg: Config{CheckpointRedisURL: endpoint, DeploymentID: deployment}, store: &journal{db: db, deployment: deployment}}
	s.store.service = s
	s.diagnostics = newDiagnostics(s, nil)
	archive := captureTrace(t, s)
	s.diagnostics.archive = archive
	return s, archive
}
func TestTraceEnvelopeAndScope(t *testing.T) {
	for _, bad := range []string{`{"a":{"b":[{"AuthorizatioN":"oops"}]}}`, `{"AuthorizationRef":false}`, `{"api\u005fkey":1}`, `{"set-cookie":""}`, `{"grant":null}`, `{"meta":{"apiKey":1},"meta":{"safe":true}}`, `{"k":1}{"k":2}`} {
		if traceSafe([]byte(bad)) {
			t.Fatalf("unexpectedly accepted %s", bad)
		}
	}
	if !traceSafe([]byte(`{"text":"Authorization: just a header in a prompt"}`)) {
		t.Fatal("ignored plain text")
	}
	s := &Service{}
	s.diagnostics = newDiagnostics(s, nil)
	j := &job{Operation: "turn", Turn: "turn", User: "u", Workspace: "w"}
	p := &v1.Plan{TracePolicy: "full", TracePrefix: traceRoot("w", "u", "turn"), TraceExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
	s.bindTrace(j, p)
	if j.TracePrefix != "" {
		t.Fatal("unauthorized recording without a configured archive")
	}
	s.diagnostics.enabled.Store(true)
	s.bindTrace(j, p)
	if j.TracePrefix != p.TracePrefix {
		t.Fatal("missing recording")
	}
	p.TracePrefix = traceRoot("w", "other", "turn")
	s.bindTrace(j, p)
	if j.TracePrefix != "" || !j.TraceIncomplete {
		t.Fatal("accepted a foreign plan")
	}
}
func stageTraceFixture(t *testing.T, s *Service, op string, n int) {
	t.Helper()
	stageTraceFixtureUnchecked(t, s, op, n)
	ctx, k := t.Context(), s.diagnostics.keys(op)
	if size := s.store.db.LLen(ctx, k[1]).Val(); size != int64(n) {
		t.Fatal("wrong spool size", size)
	}
}

func stageTraceFixtureUnchecked(t *testing.T, s *Service, op string, n int) {
	t.Helper()
	ctx := t.Context()
	j := &job{Turn: op, Operation: op, User: "u", ClaimID: "claim", Epoch: 1, Phase: notifying, TracePrefix: traceRoot("", "u", op), TraceExpiry: time.Now().Add(time.Hour).UnixMilli(), Generation: 1, token: "test"}
	tr := &turn{Service: s, j: j, input: &v1.AcquireResponse{Plan: &v1.Plan{TracePolicy: "full"}}}
	for i := 1; i <= n; i++ {
		tr.capture(&v1.TraceStep{Type: "call_llm", IterationNo: uint32(i), AttemptId: fmt.Sprintf("a-%d", i), StartMs: int64(i), EndMs: int64(i + 1)},
			map[string]any{"totalCost": 0, "totalTokens": 0, "context": map[string]string{"phase": "call_llm"}}, map[string]any{})
	}
	summary, _ := json.Marshal(map[string]any{"userId": "u", "operationId": op, "traceId": op, "startedAt": 1, "completedAt": n + 1, "completionReason": "done", "totalCost": 0, "totalTokens": 0})
	j.SummaryJSON = string(summary)
	j.Reason = "done"
	if err := s.store.db.HSet(ctx, s.store.keys(op)[0], "member", op, "phase", "committing", "leaseToken", j.token, "leaseUntilMs", time.Now().Add(time.Minute).UnixMilli(), "epoch", 1, "revision", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := tr.finalize(); err != nil {
		t.Fatal(err)
	}
}
func TestTraceRedisRecoveryAndTombstone(t *testing.T) {
	s, a := traceFixture(t)
	op := "op-fixture"
	ctx := t.Context()
	d := s.diagnostics
	stageTraceFixture(t, s, op, 65)
	a.fail = true
	if err := d.ship(ctx, op); err == nil {
		t.Fatal("missing storage fault")
	}
	if len(a.steps(t, op)) != 65 {
		t.Fatal("failed upload consumed data")
	}
	a.fail = false
	other := newDiagnostics(s, a)
	keys := d.keys(op)
	if err := s.store.db.ZAdd(ctx, keys[3], redis.Z{Member: op}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := other.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	read := func() *v1.TracePublication {
		response, err := d.Lookup(ctx, connect.NewRequest(&v1.TraceLookup{OperationIds: []string{op}}))
		if err != nil || len(response.Msg.Items) != 1 {
			t.Fatalf("lookup %v: %v", response, err)
		}
		return response.Msg.Items[0]
	}
	first := read()
	if first.CoveredSeq != 64 || first.State != "recording" || first.Revision != 1 || len(a.steps(t, op)) != 1 {
		t.Fatal(first)
	}
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	final := read()
	if final.State != "ready" || final.CoveredSeq != 65 || final.Revision != 2 || final.ExportKey == "" || len(a.objects[final.ExportKey]) == 0 {
		t.Fatal(final)
	}
	if s.store.db.HGet(ctx, keys[2], "bytes").Val() != "0" {
		t.Fatal("leaked spool bytes")
	}
	signals := connect.NewRequest(&v1.TraceSignals{OperationId: op, Epoch: 1, EventId: "signal",
		ResultJson: []byte(`[{"type":"loop.signal.unknown","timestamp":10,"data":{}}]`)})
	for range 2 {
		if _, err := d.AttachSignals(ctx, signals); err != nil {
			t.Fatal(err)
		}
	}
	if err := other.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if next := read(); next.Revision != 3 || next.Version == final.Version || next.ExportKey == final.ExportKey {
		t.Fatal(next)
	}
	cursor := ""
	for i := 1; i <= 3; i++ {
		page, err := d.Lookup(ctx, connect.NewRequest(&v1.TraceLookup{Feed: true, Cursor: cursor, Limit: 1}))
		if err != nil || len(page.Msg.Items) != 1 || page.Msg.Items[0].Revision != uint64(i) || page.Msg.Cursor == cursor {
			t.Fatalf("feed page %v: %v", page, err)
		}
		cursor = page.Msg.Cursor
	}
	if _, err := d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op})); err != nil {
		t.Fatal(err)
	}
	if disabled := read(); disabled.State != "revoked" || disabled.ExportKey != "" {
		t.Fatal("readable after revocation", disabled)
	}
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if len(a.objects) != 0 || read().State != "revoked" {
		t.Fatal("objects retained")
	}
}
