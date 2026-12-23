package worker

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// groupHost answers whole tool groups. Each call can be refused when it is
// registered or claimed, and each tool can run for as long as a test needs.
type groupHost struct {
	*planHost
	byID     map[string]*v1.Action
	refuse   func(*v1.Proposal) string // reason for a refusal at registration
	claim    func(*v1.Action) error
	shorten  func(call string) *string
	tool     func(ctx context.Context, call string)
	expires  time.Time
	requests []*v1.InvokeToolRequest
	finished []string
}

func newGroupHost(t *testing.T, calls func(round int) []*v1.ToolCall) (*groupHost, *Service, func(uint64)) {
	t.Helper()
	g := &groupHost{byID: map[string]*v1.Action{}, expires: time.Now().Add(time.Minute)}
	h, s, send := newPlanHost(t, "group", func(h *planHost) testEndpoints {
		g.planHost = h
		h.plan.Budget.MaxParallel = 4
		return g
	})
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		list := calls(n)
		if len(list) == 0 {
			return nil
		}
		return &v1.StreamModelResponse{Complete: true, FinishReason: "tool_calls", ToolCalls: list, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
	}
	return g, s, send
}

func (h *groupHost) Register(_ context.Context, r *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := new(v1.RegisterResponse)
	for _, p := range r.Msg.Proposals {
		a := &v1.Action{Proposal: p, Version: 1, Status: "approved", WaitInTurn: true}
		for _, def := range h.plan.Tools {
			if def.Name == p.Call.Name {
				a.Executor = def.Executor
			}
		}
		if h.refuse != nil {
			if reason := h.refuse(p); reason != "" {
				a.Status, a.DecisionContent, a.WaitInTurn = "rejected", reason, false
			}
		}
		h.byID[p.ActionId] = a
		out.Actions = append(out.Actions, proto.CloneOf(a))
	}
	return connect.NewResponse(out), nil
}

func (h *groupHost) Claim(_ context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := h.byID[r.Msg.ActionId]
	h.grants++
	if a == nil || a.Status != "approved" || a.Version != r.Msg.Version {
		h.t.Error("unsafe claim", r.Msg.ActionId)
	}
	if h.claim != nil {
		if err := h.claim(a); err != nil {
			return nil, err
		}
	}
	a.Status = "claimed"
	a.Version++
	return connect.NewResponse(&v1.ClaimResponse{Grant: "secret-grant", Action: proto.CloneOf(a), DispatchId: a.Proposal.DispatchId, ExpiresAtMs: h.expires.UnixMilli()}), nil
}

func (h *groupHost) InvokeTool(ctx context.Context, r *connect.Request[v1.InvokeToolRequest], s *connect.ServerStream[v1.InvokeToolResponse]) error {
	q := r.Msg
	h.mu.Lock()
	h.invoked++
	h.requests = append(h.requests, q)
	h.mu.Unlock()
	if h.tool != nil {
		h.tool(ctx, q.Call.Id)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	now := time.Now().UnixMilli()
	raw := `{"content":"` + q.Call.Id + ` done"}`
	return s.Send(&v1.InvokeToolResponse{Seq: 1, DispatchId: q.DispatchId, Complete: true, Receipt: &v1.Receipt{ReceiptId: "r-" + q.ActionId, ActionId: q.ActionId, DispatchId: q.DispatchId, Status: "completed", StartedAtMs: now, FinishedAtMs: now, ResultJson: raw, ResultDigest: sum([]byte(raw))}})
}

func (h *groupHost) RecordReceipt(_ context.Context, r *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := h.byID[r.Msg.ActionId]
	if a.Receipt == nil {
		a.Status, a.Receipt = r.Msg.Receipt.Status, r.Msg.Receipt
		a.Version++
		h.finished = append(h.finished, a.Proposal.Call.Id)
	}
	res := &v1.RecordReceiptResponse{Version: a.Version}
	if h.shorten != nil {
		res.Content = h.shorten(a.Proposal.Call.Id)
	}
	return connect.NewResponse(res), nil
}

func (h *groupHost) result(t *testing.T) *v1.ModelResult {
	t.Helper()
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.submitted[len(h.submitted)-1].GetResult()
}

func toolCall(name, id, args string) *v1.ToolCall {
	return &v1.ToolCall{Id: id, Name: name, ArgumentsJson: args}
}

func contents(inputs []*v1.ModelMessage) []string {
	var out []string
	for _, m := range inputs {
		out = append(out, m.Role+":"+m.ToolCallId+":"+m.Content)
	}
	return out
}

// One call the model got wrong is answered. The other calls still run and the
// model can correct itself.
func TestUnusableCallsAreAnswered(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "good", `{"n":1}`), toolCall("look_up", "typo", `{}`), toolCall("lookup", "cut", `{"n":`), toolCall("lookup", "empty", ``)}
	})
	h.refuse = func(p *v1.Proposal) string {
		switch {
		case p.Call.Name == "look_up":
			if p.Target != "" || p.DefinitionVersion != 0 {
				t.Error("an unknown tool was bound to a definition")
			}
			return "no such tool"
		case p.Call.ArgumentsJson != "" && !strings.HasSuffix(p.Call.ArgumentsJson, "}"):
			return "arguments cut off"
		}
		return ""
	}
	send(1)
	result := h.result(t)
	if result.ErrorMessage != "" || result.FinishReason != "stop" || len(result.Runs) != 2 {
		t.Fatal("an unusable call ended the turn", result.FinishReason, len(result.Runs))
	}
	want := []string{"tool:good:good done", "tool:typo:no such tool", "tool:cut:arguments cut off", "tool:empty:empty done"}
	if got := contents(result.Runs[1].Inputs); !slices.Equal(got, want) || h.invoked != 2 {
		t.Fatal("wrong results", got, h.invoked)
	}
}

// The host applies the length set on the agent. The model reads that text and
// not the original of the receipt, also when a device sent it directly.
func TestHostShortensResult(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "long", `{}`), toolCall("lookup", "short", `{}`)}
	})
	h.shorten = func(call string) *string {
		if call == "long" {
			return proto.String("lon [cut]")
		}
		return nil
	}
	send(1)
	result := h.result(t)
	if result.ErrorMessage != "" || len(result.Runs) != 2 {
		t.Fatal("the turn did not finish", result.ErrorMessage, len(result.Runs))
	}
	if got := contents(result.Runs[1].Inputs); !slices.Equal(got, []string{"tool:long:lon [cut]", "tool:short:short done"}) {
		t.Fatal("wrong results", got)
	}
}

// Everything except the text stays as it was sent, with its own digest.
func TestReplaceContentKeepsOtherFields(t *testing.T) {
	raw := `{"content":"long","success":true,"state":{"id":12345678901234567890,"images":[{"url":"u"}]}}`
	r := &v1.Receipt{ResultJson: raw, ResultDigest: sum([]byte(raw))}
	if err := replaceContent(r, "cut \"here\""); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.ResultJson, "12345678901234567890") || !bytes.Equal(r.ResultDigest, sum([]byte(r.ResultJson))) {
		t.Fatal("the receipt changed", r.ResultJson)
	}
	if text, parts := actionOutput(&v1.Action{Receipt: r}); text != `cut "here"` || len(parts) != 1 {
		t.Fatal("wrong output", text, parts)
	}
}

func TestRepeatedUnknownToolsStop(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		return []*v1.ToolCall{toolCall("look_up_"+strings.Repeat("x", round), "typo", `{}`)}
	})
	h.refuse = func(p *v1.Proposal) string { return "no tool is named " + p.Call.Name }
	send(1)
	if result := h.result(t); result.FinishReason != "tool_call_repeat_limit" || result.ErrorMessage != "" || len(result.Runs) != 3 {
		t.Fatal("the model kept calling tools that do not exist", result.FinishReason, len(result.Runs))
	}
}

// A repeated key keeps its last value on both the approval card and the
// executor, as in the legacy runtime.
func TestOnlyUnreadableArgumentsAreNotExecuted(t *testing.T) {
	const twice = `{"path":"a","path":"b"}`
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "list", `["a"]`), toolCall("lookup", "twice", twice)}
	})
	send(1)
	result := h.result(t)
	if result.ErrorMessage != "" || len(result.Runs) != 2 || h.invoked != 1 || h.requests[0].Call.ArgumentsJson != twice {
		t.Fatal("wrong calls", result.FinishReason, len(result.Runs), h.invoked)
	}
	if got := contents(result.Runs[1].Inputs); !strings.Contains(got[0], "one JSON object") || got[1] != "tool:twice:twice done" {
		t.Fatal("wrong results", got)
	}
}

func TestReplacedToolDoesNotEndTurn(t *testing.T) {
	const text = "Tool update for lookup (old-call): " + changedContent
	h, _, send := newSlowHost(t, "replaced")
	send(1)
	await(t, h.started)
	h.deliver(approvedPrior("op1", 6), send)
	result := h.result(t)
	if result.ErrorMessage != "" || result.FinishReason != "stop" || len(result.Runs) != 2 || h.invoked+h.grants != 0 {
		t.Fatal("a replaced tool ended the turn or ran", result.FinishReason, len(result.Runs), h.invoked, h.grants)
	}
	if in := result.Runs[1].Inputs; len(in) != 1 || in[0].Content != text {
		t.Fatal("the model was not told", in)
	}
}

func TestRefusedClaimDoesNotEndTurn(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "a", `{}`), toolCall("lookup", "b", `{}`)}
	})
	h.claim = func(a *v1.Action) error {
		if a.Proposal.Call.Id == "a" {
			return connect.NewError(connect.CodePermissionDenied, errors.New("REVOKED"))
		}
		return nil
	}
	send(1)
	result := h.result(t)
	if result.ErrorMessage != "" || result.FinishReason != "stop" || len(result.Runs) != 2 {
		t.Fatal("one refused call ended the turn", result.FinishReason, len(result.Runs))
	}
	if got := contents(result.Runs[1].Inputs); !slices.Equal(got, []string{"tool:a:" + changedContent, "tool:b:b done"}) {
		t.Fatal("wrong results", got)
	}
}

// The time to decide and the time to run are separate limits.
func TestApprovalAndExecutionDeadlines(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "a", `{}`)}
	})
	h.plan.Tools[0].TimeoutMs = 1000
	h.expires = time.Now().Add(30 * time.Hour)
	before := time.Now()
	send(1)
	h.result(t)
	for _, a := range h.byID {
		if wait := time.UnixMilli(a.Proposal.DeadlineMs).Sub(before); wait < 24*time.Hour-time.Second || wait > 24*time.Hour+time.Minute {
			t.Error("wrong time to decide", wait)
		}
	}
	if len(h.requests) != 1 || h.requests[0].DeadlineMs != h.expires.UnixMilli() {
		t.Error("the execution limit did not start at the claim")
	}
}

func TestParkedToolWaitsForItsOwnLimit(t *testing.T) {
	tr := localJournal(t)
	tr.input.Plan.Budget.DeadlineMs = time.Now().Add(10 * time.Hour).UnixMilli()
	tr.input.Plan.Tools = []*v1.ToolDefinition{{Name: "tool", TimeoutMs: 120_000}}
	call := toolCall("tool", "call", "{}")
	tr.action(&v1.Action{Proposal: &v1.Proposal{ActionId: "action", Call: call, OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn, DeadlineMs: time.Now().Add(24 * time.Hour).UnixMilli()}, Status: "claimed", Executor: "device", WaitInTurn: true, Version: 2})
	if err := tr.collect(nil); err != nil || tr.j.Phase != parking {
		t.Fatal(err, tr.j.Phase)
	}
	if wait := time.Until(time.UnixMilli(tr.j.DeadlineMS)); wait > 3*time.Minute || wait < time.Minute {
		t.Fatal("a running tool can hold the turn for", wait)
	}
}

func TestExpiredCallIsExplained(t *testing.T) {
	a := &v1.Action{Status: "expired", Proposal: &v1.Proposal{ActionId: "a"}}
	if text, _ := actionOutput(a); text != "No answer was received in time, so this request expired and the run was stopped." {
		t.Fatalf("the model received %q", text)
	}
	a.DecisionContent = "host explanation"
	if text, _ := actionOutput(a); text != "host explanation" {
		t.Fatalf("lost the explanation: %q", text)
	}
}

// User text enters through the message history. Commands with a body have no
// sender, and accepting one would bypass the checks on that path.
func TestAppendRejectsMessageBodies(t *testing.T) {
	_, s, _ := newPlanHost(t, "")
	for _, kind := range []string{"parent", "instruction"} {
		_, err := s.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: "t", Command: &v1.Command{CommandId: "c-" + kind, Kind: kind, MessageId: "m", Text: "do this"}}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", kind, err)
		}
	}
}

// A tool can outlast several authorization refreshes.
func TestRunningToolSurvivesFailedRefresh(t *testing.T) {
	h, s, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return []*v1.ToolCall{toolCall("lookup", "slow", `{}`)}
	})
	s.cfg.renewal = 100 * time.Millisecond
	running, failed := false, 0
	h.syncHook = func() (*v1.SyncResponse, error) {
		if running && failed < 1 {
			failed++
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("host restarting"))
		}
		return nil, nil
	}
	h.tool = func(ctx context.Context, _ string) {
		h.mu.Lock()
		running = true
		h.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-time.After(600 * time.Millisecond):
		}
	}
	send(1)
	result := h.result(t)
	if failed != 1 || h.invoked != 1 || len(result.Runs) != 2 || contents(result.Runs[1].Inputs)[0] != "tool:slow:slow done" {
		t.Fatal("a failed refresh cancelled the tool", failed, h.invoked, result.FinishReason)
	}
}

// The stop can be read while later calls of the same group are still starting.
func TestStopDuringLaunchCancelsRunningTools(t *testing.T) {
	tr := localJournal(t)
	work, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.early = &earlyTools{cancel: cancel, done: make(chan error, 1), updates: make(chan progressMessage), remaining: 1}
	tr.state.NextIntent = "stopped"
	returned := make(chan error, 1)
	go func() { returned <- tr.waitTools(t.Context()) }()
	select {
	case err := <-returned:
		if err != nil || work.Err() == nil {
			t.Fatal("the running tool was not cancelled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the stop waited for the running tool")
	}
}
