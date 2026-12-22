package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func enableEvidenceFixture(tr *turn) {
	tr.diagnostics = newDiagnostics(tr.Service, nil)
	tr.diagnostics.enabled.Store(true)
	p := tr.input.Plan
	p.TracePolicy = "full"
	p.TracePrefix = traceRoot(tr.j.Workspace, tr.j.User, tr.j.Operation)
	p.TraceExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	tr.bindTrace(tr.j, p)
}

func TestEvidenceSuffixes(t *testing.T) {
	tr := localJournal(t)
	enableEvidenceFixture(tr)
	msgs := tr.input.Messages
	const baseline = "baseline-never-repeated"
	msgs[0].Content = baseline + strings.Repeat("x", 128<<10)
	var total int
	for i := 1; i <= 816; i++ {
		digest := fmt.Sprint("digest-", i)
		req := &v1.StreamModelRequest{PlanDigest: digest, Plan: tr.input.Plan, Messages: msgs, SystemRole: "system"}
		sent := tr.compactRequest(req)
		suffix := fmt.Sprintf(`{"role":"assistant","content":"value-%d"}`, i)
		e := &v1.RequestEvidence{Digest: digest, Disposition: "sent"}
		if i == 1 {
			e.DispatchedAtMs = 1700000000123
			if sent.AcceptEvidenceDelta {
				t.Fatal("negotiated without baseline")
			}
			suffix = `{"role":"system","content":"system"},{"role":"user","content":"` + msgs[0].Content + `"}`
		} else {
			if !sent.AcceptEvidenceDelta || len(sent.Messages) != 1 || int(sent.RetainPrefix) != i-1 {
				t.Fatal("request was not compacted", i)
			}
			e.RetainedMessages = uint32(i)
			e.MessageBaseDigest = sent.BaseDigest
		}
		e.RequestJson = `{"temperature":0,"model":"model","messages":[` + suffix + `]}`
		tr.prefix, tr.prefixDigest = msgs, digest
		run := &v1.RunRecord{IterationNo: uint32(i), AttemptId: digest, Response: &v1.ModelMessage{Role: "assistant", Content: fmt.Sprint("value-", i+1)}}
		tr.traceModel(req, run, e)
		if tr.j.TraceIncomplete || len(tr.j.traceRecords) != 1 {
			t.Fatal("lost capture", i)
		}
		var batch v1.TraceBatch
		if err := proto.Unmarshal(tr.j.traceRecords[0].data[1:], &batch); err != nil {
			t.Fatal(err)
		}
		payload := batch.Steps[0].Payload
		if (i == 1) != bytes.Contains(payload, []byte(`"dispatchedAt":1700000000123`)) || bytes.Contains(payload, []byte(`"dispatchedAt":0`)) {
			t.Fatal("trace should include dispatch only when observed")
		}
		if i > 1 {
			if len(payload) > 2048 || bytes.Contains(payload, []byte(baseline)) || !bytes.Contains(payload, []byte(fmt.Sprintf(`"base":"list-%d"`, i-1))) {
				t.Fatal("history copied or missing parent", i, len(payload))
			}
			total += len(payload)
		}
		var step struct {
			ContextEngine struct {
				Pool      map[string]json.RawMessage
				OutputRef string
			}
		}
		if err := json.Unmarshal(payload, &step); err != nil {
			t.Fatal(err)
		}
		if len(step.ContextEngine.Pool[step.ContextEngine.OutputRef]) == 0 || tr.traceCount != i+1 {
			t.Fatal("invalid list head")
		}
		tr.j.traceRecords = nil
		msgs = append(msgs, run.Response)
	}
	t.Logf("diagnostic bytes for 815 suffixes: %d, mean %.1f", total, float64(total)/815)
	// A pre-cursor adapter starts a full projection on reacquisition.
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	cold := reopenLocal(t, tr)
	if cold.j.TraceSeq != 816 || cold.traceCount != 0 || cold.traceList != "" || cold.tracePool != nil {
		t.Fatal("diagnostics leaked into execution checkpoint")
	}
}

func TestRestoreEvidenceCursorAfterTool(t *testing.T) {
	tr := localJournal(t)
	enableEvidenceFixture(tr)
	req := &v1.StreamModelRequest{Plan: tr.input.Plan, PlanDigest: "first", Messages: tr.input.Messages}
	run := &v1.RunRecord{IterationNo: 1, AttemptId: "first", Response: &v1.ModelMessage{Role: "assistant", Content: "next"}}
	cursor := &v1.ProjectionCursor{RequestDigest: "first", Count: 1, ProjectionDigest: strings.Repeat("a", 64)}
	tr.traceModel(req, run, &v1.RequestEvidence{Digest: "first", RequestJson: `{"messages":[{"role":"user","content":"one"}]}`, ProjectionCursor: cursor})
	tr.state.Runs = append(tr.state.Runs, run)
	tr.traceTool(&v1.Action{Proposal: &v1.Proposal{Call: &v1.ToolCall{Name: "tool"}, ActionId: "action", IterationNo: 1}}, &v1.ModelMessage{Role: "tool", Content: "result"})
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	cold := reopenLocal(t, tr)
	if cold.tracePool != nil || cold.traceList != "list-1" || cold.j.TraceSeq != 2 || cold.state.EvidenceSeq != 1 {
		t.Fatal("wrong restored evidence head")
	}
	next := &v1.StreamModelRequest{Plan: cold.input.Plan, PlanDigest: "second", Messages: cold.history()}
	sent := cold.compactRequest(next)
	if !sent.AcceptEvidenceDelta || !proto.Equal(sent.EvidenceBase, cursor) || len(sent.Messages) != 2 || sent.BaseDigest != "" {
		t.Fatal("handoff must send the full business input and separate cursor")
	}
	e := &v1.RequestEvidence{Digest: "second", RequestJson: `{"messages":[{"role":"assistant","content":"next"}]}`, RetainedMessages: 1, MessageBaseDigest: "first"}
	cold.traceModel(next, &v1.RunRecord{IterationNo: 2, Response: &v1.ModelMessage{}}, e)
	if cold.j.TraceIncomplete || cold.state.EvidenceBase != nil || cold.traceList != "list-3" ||
		len(cold.j.traceRecords) != 1 || !bytes.Contains(cold.j.traceRecords[0].data, []byte(`"base":"list-1"`)) {
		t.Fatal("wrong base across intervening tool or unconfirmed cursor reused")
	}
}

func TestForgetInvalidProjectionCursor(t *testing.T) {
	tr := localJournal(t)
	enableEvidenceFixture(tr)
	tr.j.TraceSeq = 2
	for _, seq := range []uint64{0, 1, 3} {
		tr.state.EvidenceBase = &v1.ProjectionCursor{RequestDigest: "req", Count: 1, ProjectionDigest: strings.Repeat("1", 64)}
		tr.state.EvidenceSeq = seq
		if seq == 1 {
			tr.state.EvidenceBase.ProjectionDigest = strings.Repeat("z", 64)
		}
		tr.restoreProjection()
		if tr.state.EvidenceBase != nil || tr.state.EvidenceSeq != 0 || tr.traceList != "" || tr.j.TraceIncomplete {
			t.Fatal("invalid hint affected execution", seq)
		}
	}
}

func TestNeverAttachAStaleEvidenceBase(t *testing.T) {
	tr := localJournal(t)
	enableEvidenceFixture(tr)
	req := &v1.StreamModelRequest{Plan: tr.input.Plan, PlanDigest: "attempt", Messages: tr.input.Messages}
	for _, e := range []*v1.RequestEvidence{
		{Digest: "attempt", MessageBaseDigest: "other", RetainedMessages: 1, RequestJson: `{"messages":[]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 2, RequestJson: `{"messages":[]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 1, RequestJson: `{"messages":[{}]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 1},
		{Digest: "attempt", RequestJson: `{"messages":null}`},
		{Digest: "attempt", RequestJson: `{"messages":"bad"}`},
	} {
		tr.traceDigest, tr.traceCount, tr.traceList = "base", 1, "list-0"
		tr.j.TraceIncomplete = false
		tr.traceModel(req, &v1.RunRecord{IterationNo: 1, Response: &v1.ModelMessage{}}, e)
		if !tr.j.TraceIncomplete || tr.traceDigest != "" || tr.traceList != "" {
			t.Error("stale evidence accepted")
		}
	}
}

func TestEvidenceToolBaselineHasOnlyModelFields(t *testing.T) {
	tr := localJournal(t)
	enableEvidenceFixture(tr)
	def := &v1.ToolDefinition{
		Name: "list_files", Description: "List files", SchemaJson: `{"type":"object","properties":{"dir":{"type":"string"}}}`,
		Namespace: "internal-namespace", Executor: "device", Target: "private-device", Scopes: []string{"shared-scope"},
		DeviceOwnerId: "device-owner", DeviceGrantRevision: "grant-revision", Version: 42, ReadOnly: true,
	}
	tr.input.Plan.Tools = []*v1.ToolDefinition{def}
	before := proto.CloneOf(tr.input.Plan)
	req := &v1.StreamModelRequest{Plan: tr.input.Plan, PlanDigest: "first", Messages: tr.input.Messages}
	tr.traceModel(req, &v1.RunRecord{IterationNo: 1, AttemptId: "first", Response: &v1.ModelMessage{Role: "assistant"}}, nil)
	if tr.j.TraceIncomplete || len(tr.j.traceRecords) != 1 || !proto.Equal(before, tr.input.Plan) {
		t.Fatal("tool projection changed the plan or lost a valid step")
	}
	var batch v1.TraceBatch
	if err := proto.Unmarshal(tr.j.traceRecords[0].data[1:], &batch); err != nil {
		t.Fatal(err)
	}
	raw := batch.Steps[0].Payload
	var step struct{ ToolsetBaseline json.RawMessage }
	if err := json.Unmarshal(raw, &step); err != nil {
		t.Fatal(err)
	}
	want := `{"tools":[{"function":{"description":"List files","name":"list_files","parameters":{"type":"object","properties":{"dir":{"type":"string"}}}},"type":"function"}]}`
	if string(step.ToolsetBaseline) != want {
		t.Errorf("unexpected baseline: %s", step.ToolsetBaseline)
	}
	for _, secret := range []string{"internal-namespace", "private-device", "shared-scope", "device-owner", "grant-revision"} {
		if bytes.Contains(raw, []byte(secret)) {
			t.Errorf("leaked %q", secret)
		}
	}
}
