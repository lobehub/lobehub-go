package worker

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// Exercise the same loop over synthetic adapter frames and the optional
// native SDK fixture. Only the boundaries in this test own the mutable plan.
type routeMatrixHost struct {
	*parallelHost
	background bool
	wake       func(uint64)
	child      *v1.Action
}

func matrixTool(name string, version uint64) *v1.ToolDefinition {
	return &v1.ToolDefinition{Name: name, ApiName: name, Namespace: "test", Version: version,
		Description: fmt.Sprintf("version-%d ", version) + strings.Repeat("Search authorized entries. ", 18),
		SchemaJson:  `{"type":"object","properties":{"n":{"type":"number"}}}`,
		Executor:    "adapter", Target: "test", ReadOnly: true, WaitInTurn: true, TimeoutMs: 60000}
}

func (h *routeMatrixHost) Register(ctx context.Context, req *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	if !h.background || len(req.Msg.Proposals) != 1 || req.Msg.Proposals[0].IterationNo != 2 {
		return h.parallelHost.Register(ctx, req)
	}
	// The host starts this child. The parent must not acquire its grant.
	h.mu.Lock()
	p := req.Msg.Proposals[0]
	if h.byID[p.ActionId] != nil {
		h.t.Error("duplicate child")
	}
	h.child = &v1.Action{Proposal: p, Version: 2, Executor: "child", Status: "claimed"}
	h.byID[p.ActionId] = h.child
	out := proto.CloneOf(h.child)
	h.advance(2)
	seq := uint64(1 + len(h.commands))
	h.mu.Unlock()
	h.wake(seq)
	return connect.NewResponse(&v1.RegisterResponse{Actions: []*v1.Action{out}}), nil
}

func (h *routeMatrixHost) RecordReceipt(ctx context.Context, req *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	res, err := h.parallelHost.RecordReceipt(ctx, req)
	if err != nil {
		return nil, err
	}
	if res.Msg.Duplicate {
		return res, nil
	}
	h.mu.Lock()
	iterationNo := h.byID[req.Msg.ActionId].Proposal.IterationNo
	if iterationNo == 3 && h.child != nil {
		// Completion races the switch back. Replay a stale running update
		// behind it to exercise version ordering at the same time.
		a := h.child
		stale := proto.CloneOf(a)
		stamp := time.Now().UnixMilli()
		body := `{"content":"late-child-42"}`
		a.Status = "completed"
		a.Version++
		a.Receipt = &v1.Receipt{ActionId: a.Proposal.ActionId, DispatchId: a.Proposal.DispatchId, ReceiptId: "late", Status: "completed", StartedAtMs: stamp, FinishedAtMs: stamp, ResultJson: body, ResultDigest: sum([]byte(body))}
		for _, snapshot := range []*v1.Action{a, stale, a} {
			seq := uint64(2 + len(h.commands))
			kind := "receipt"
			if snapshot.Receipt == nil {
				kind = "decision"
			}
			h.commands = append(h.commands, &v1.Command{Seq: seq, CommandId: fmt.Sprint("child-", seq), Kind: kind, Action: proto.CloneOf(snapshot)})
		}
	}
	h.advance(iterationNo)
	seq := uint64(len(h.commands) + 1)
	h.mu.Unlock()
	h.wake(seq)
	return res, nil
}

func (h *routeMatrixHost) advance(iterationNo uint32) {
	p := h.plan
	p.Versions.Tools++
	switch iterationNo {
	case 1:
		read := matrixTool("read", 8)
		if h.background {
			read.Executor, read.WaitInTurn = "child", false
		}
		p.Tools = append(p.Tools, read)
		h.commands = append(h.commands, &v1.Command{Seq: uint64(len(h.commands) + 2), CommandId: "tools-changed", Kind: "invalidate"})
		return
	case 2:
		p.Route.Provider, p.Route.Model, p.Route.RouteRef, p.Route.AuthorizationRef = "anthropic", "claude-opus-4-8", "matrix-b", "account-b"
		p.Tools = []*v1.ToolDefinition{matrixTool("read", 9)}
		p.Materials = []*v1.Material{{Kind: "identity", Id: "identity", Text: "current-identity", Required: true, Version: 2}}
		p.Versions.Instructions++
	case 3:
		p.Route.Provider, p.Route.Model, p.Route.RouteRef, p.Route.AuthorizationRef = "openai", "gpt-5.6-sol", "matrix-a-return", "account-a-rotated"
		p.Tools = []*v1.ToolDefinition{matrixTool("lookup", 10)}
	default:
		h.t.Error("the matrix dispatched an extra tool")
	}
	p.Versions.Route++
	p.Versions.Authorization++
	seq := uint64(len(h.commands) + 2)
	h.commands = append(h.commands, &v1.Command{Seq: seq, Kind: "switch", CommandId: fmt.Sprint("switch-", seq), Provider: p.Route.Provider, Model: p.Route.Model})
}

func (h *planHost) matrixCall(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
	switch i {
	case 2:
		return rejection(q, "unsupported_tool_delta", "rejected")
	case 4:
		return rejection(q, "compaction_required", "not_sent")
	case 5:
		h.summarize()
		return compacted(q, "sent")
	case 1, 3, 6:
		name := "read"
		if q.IterationNo == 1 {
			name = "lookup"
		}
		f := makeCalls(q, &v1.ToolCall{Name: name, Id: fmt.Sprint("use_", q.IterationNo), ArgumentsJson: fmt.Sprintf(`{"n":%d}`, q.IterationNo), Signature: "private-call"})
		f.TextDelta, f.ReasoningDelta, f.ReasoningSignature = "visible", "private-thinking", "private-signature"
		return f
	}
	return nil
}

func TestSwitchCompactionRetryMatrix(t *testing.T) {
	t.Run("synchronous", func(t *testing.T) { runRouteMatrix(t, nil, false) })
	t.Run("late-child", func(t *testing.T) { runRouteMatrix(t, nil, true) })
}

func runRouteMatrix(t *testing.T, remote rpc.AdapterServiceClient, background bool) {
	t.Helper()
	m := &routeMatrixHost{parallelHost: &parallelHost{byID: map[string]*v1.Action{}}, background: background}
	h, svc, wake := newPlanHost(t, "matrix", func(host *planHost) testEndpoints {
		m.planHost = host
		return m
	})
	h.provider = h.matrixCall
	m.wake = wake
	p := h.plan
	p.Features = append(p.Features, compiler.ToolAnchorFeature, "switch.v1")
	p.Route.Provider, p.Route.Model, p.Route.RouteRef, p.Route.AuthorizationRef = "openai", "gpt-5.6-sol", "matrix-a", "account-a"
	p.Route.Capabilities = append(p.Route.Capabilities, "signatures", "reasoning")
	p.Tools = []*v1.ToolDefinition{matrixTool("lookup", 7)}
	p.Materials = []*v1.Material{
		{Kind: "identity", Id: "identity", Text: "initial-identity", Required: true, Version: 1},
		{Kind: "instruction", Id: "rule", Text: "removed-rule", Required: true, Version: 1},
		{Kind: "catalog", Origin: "agent:agent", Id: "documents", Text: `{"id":"document:old","filename":"revoked-material"}`, Version: 1},
	}
	for n := range 18 {
		h.history = append(h.history, &v1.ModelMessage{Role: "user", Id: fmt.Sprintf("history-%d", n), Content: strings.Repeat("fact ", 90)})
	}
	h.baseline = &v1.HistoryBaseline{Digest: "full", Messages: append(slices.Clone(h.history), &v1.ModelMessage{Id: "u", Role: "user", Content: "task"})}
	var adapter *localSDK
	if remote != nil {
		adapter = &localSDK{AdapterServiceClient: svc.adapter, remote: remote}
		svc.adapter = adapter
	}
	wake(1)
	await(t, h.done)
	h.awaitDiagnostics(t)
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.submitted[0].GetResult()
	attempts, expected := len(h.input), 7
	if adapter != nil {
		// The native fixture has no stored conversation to compact.
		attempts, expected = int(adapter.requests.Load()), 5
	}
	want := 3
	if background {
		want = 2
	}
	if out.FinishReason != "stop" || len(out.Runs) != 4 || h.invoked != want || h.grants != want || attempts != expected || len(m.byID) != 3 {
		t.Fatalf("reason=%s iterations=%d effects=%d grants=%d attempts=%d actions=%d", out.FinishReason, len(out.Runs), h.invoked, h.grants, attempts, len(m.byID))
	}
	for _, a := range m.byID {
		proposal := a.Proposal
		if a.Status != "completed" || proposal.DefinitionVersion != uint64(6+proposal.IterationNo) {
			t.Fatal("proposal used stale authority", proposal.IterationNo, proposal.DefinitionVersion)
		}
	}
	if background {
		running, late := 0, 0
		for _, run := range out.Runs {
			for _, in := range run.Inputs {
				if in.Role == "tool" && in.ToolCallId == "use_2" && strings.Contains(in.Content, `"state":"running"`) {
					running++
				}
				if in.Role == "user" && strings.Contains(in.Content, "late-child-42") {
					late++
				}
			}
		}
		if running != 1 || late != 1 {
			t.Fatal("running/late result", running, late)
		}
	}
	if adapter != nil {
		return
	}
	seen := map[string]bool{}
	for i, q := range h.input {
		if q.BaseDigest != "" || q.AttemptId == "" || seen[q.AttemptId] {
			t.Fatal("prefix or attempt reused", i)
		}
		seen[q.AttemptId] = true
		route := q.Plan.Route
		expected := []string{"matrix-a", "matrix-a", "matrix-a", "matrix-b", "matrix-b", "matrix-b", "matrix-a-return"}[i]
		authority := map[string]string{"matrix-a": "account-a", "matrix-b": "account-b", "matrix-a-return": "account-a-rotated"}
		if route.RouteRef != expected || route.AuthorizationRef != authority[expected] || q.IterationNo != []uint32{1, 2, 2, 3, 3, 3, 4}[i] {
			t.Fatal("incorrect plan", i, q.IterationNo, route.RouteRef)
		}
		sets := [][]uint64{{7}, {7, 8}, {7, 8}, {9}, {9}, {9}, {10}}
		var versions []uint64
		for _, tool := range q.Plan.Tools {
			versions = append(versions, tool.Version)
		}
		if !slices.Equal(versions, sets[i]) {
			t.Fatal("tool revisions", i, versions)
		}
		for j, entry := range q.Messages {
			if entry.Signature != "" || entry.Reasoning != "" {
				t.Fatal("private state crossed a plan boundary", i)
			}
			for _, c := range entry.ToolCalls {
				if c.Signature != "" || j+1 == len(q.Messages) || q.Messages[j+1].ToolCallId != c.Id {
					t.Fatal("private or unpaired tool call", i)
				}
			}
		}
		if compacted := q.Messages[0].Id == "group" || len(q.Messages) > 1 && q.Messages[1].Id == "group"; compacted != (i >= 5) || (q.Purpose != "") != (i == 4) {
			t.Fatal("the summary did not replace the history", i, q.Purpose, messageIDs(q.Messages))
		}
		if i >= 3 {
			raw, _ := proto.Marshal(q)
			for _, stale := range []string{"initial-identity", "removed-rule", "revoked-material"} {
				if strings.Contains(string(raw), stale) {
					t.Fatal("stale authorization or material", i)
				}
			}
		}
	}
	if !slices.Contains(h.input[1].Plan.Features, compiler.ToolAnchorFeature) || slices.Contains(h.input[2].Plan.Features, compiler.ToolAnchorFeature) {
		t.Fatal("old channel or rejected tool encoding was reused")
	}
}
