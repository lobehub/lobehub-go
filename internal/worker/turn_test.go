package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

type planHost struct {
	rpc.UnimplementedLeaseServiceHandler
	rpc.UnimplementedAdapterServiceHandler
	rpc.UnimplementedActionServiceHandler
	mu                            sync.Mutex
	archive                       *testTraceArchive
	endpoints                     testEndpoints
	registered                    []*v1.Action
	progress                      []*v1.SaveProgressRequest
	adoptions                     []*v1.AdoptFollowUpsRequest
	adopt                         func(*v1.AdoptFollowUpsRequest) (*v1.AdoptFollowUpsResponse, error)
	syncHook                      func() (*v1.SyncResponse, error)
	progressErr                   error
	edits                         uint64 // history edits after admission
	failReceipt                   bool
	failProgress                  bool
	rawCommits                    []*v1.CommitRequest
	t                             *testing.T
	scenario                      string
	viewer                        string // set for the run of a share visitor
	plan                          *v1.Plan
	commands                      []*v1.Command
	history                       []*v1.ModelMessage
	baseline                      *v1.HistoryBaseline // replaces the admitted history
	provider                      func(int, *v1.StreamModelRequest) *v1.StreamModelResponse
	waiting                       *v1.Recovery
	action                        *v1.Action
	input                         []*v1.StreamModelRequest
	submitted                     []*v1.CommitRequest
	traces                        []*v1.TraceStep
	grants, invoked, acquisitions int
	parked, first, done           chan struct{}
}

type testEndpoints interface {
	Register(context.Context, *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error)
	rpc.ActionServiceHandler
	rpc.AdapterServiceHandler
}

func newPlanHost(t *testing.T, scenario string, override ...func(*planHost) testEndpoints) (*planHost, *Service, func(uint64)) {
	t.Helper()
	_, cfg, _ := fixture(t)
	h := &planHost{t: t, scenario: scenario, done: make(chan struct{}), parked: make(chan struct{}), first: make(chan struct{})}
	h.plan = &v1.Plan{Generation: 1, Features: features(), CauseId: "origin", TracePolicy: "full", Route: &v1.Route{Model: "model", Provider: "provider", Capabilities: []string{"text", "tools"}, ContextWindow: 8192, ReservedOutput: 1024, RouteRef: "route"}, Versions: &v1.Versions{Route: 1}, Budget: &v1.Budget{MaxRuns: 8, DeadlineMs: time.Now().Add(time.Hour).UnixMilli()}, Tools: []*v1.ToolDefinition{{Name: "lookup", Namespace: "test", ApiName: "lookup", Version: 7, Executor: "adapter", Target: "test", ReadOnly: true, WaitInTurn: true, TimeoutMs: 60_000}}}
	h.plan.TracePrefix = traceRoot("", "owner", "op1")
	h.plan.TraceExpiresAtMs = time.Now().Add(24 * time.Hour).UnixMilli()
	h.plan.Features = []string{"turn.v1", "sync.v1", "actions.v1", "trace.v1"}
	mux := http.NewServeMux()
	mux.Handle(rpc.NewLeaseServiceHandler(h))
	var endpoints testEndpoints = h
	if len(override) > 0 {
		endpoints = override[0](h)
	}
	h.endpoints = endpoints
	mux.Handle(rpc.NewAdapterServiceHandler(endpoints))
	mux.Handle(rpc.NewActionServiceHandler(endpoints))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	cfg.HostURL, cfg.AdapterURL = server.URL, server.URL
	svc, client := start(t, cfg)
	h.archive = captureTrace(t, svc)
	return h, svc, func(seq uint64) { h.submit(t, client, cfg, seq) }
}

func (h *planHost) submit(t *testing.T, client rpc.DispatchServiceClient, cfg Config, seq uint64) {
	t.Helper()
	h.mu.Lock()
	plan := proto.CloneOf(h.plan)
	commands := make([]*v1.Command, 0, len(h.commands))
	for _, cmd := range h.commands {
		if cmd.Seq <= seq {
			commands = append(commands, proto.CloneOf(cmd))
		}
	}
	h.mu.Unlock()
	if seq == 1 {
		if _, err := client.Start(t.Context(), request(admission(wake(), plan), cfg.ServiceToken)); err != nil {
			t.Fatal(err)
		}
		return
	}
	if len(commands) == 0 {
		t.Fatal("missing command for notification")
	}
	for _, cmd := range commands {
		if _, err := client.Append(t.Context(), request(&v1.AppendRequest{TurnId: "op1", Generation: 1, Command: cmd, Wake: true}, cfg.ServiceToken)); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *planHost) awaitDiagnostics(t *testing.T) {
	t.Helper()
	steps := h.archive.steps(t, "op1")
	for _, step := range steps {
		if !bytes.Equal(step.Digest, sum(step.Payload)) || !json.Valid(step.Payload) || bytes.Contains(step.Payload, []byte("secret-grant")) {
			t.Fatal("invalid diagnostics")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.traces = steps
}

func (h *planHost) SaveProgress(ctx context.Context, req *connect.Request[v1.SaveProgressRequest]) (*connect.Response[v1.SaveProgressResponse], error) {
	q := req.Msg
	h.mu.Lock()
	h.progress = append(h.progress, proto.CloneOf(q))
	if h.progressErr != nil {
		defer h.mu.Unlock()
		return nil, h.progressErr
	}
	if h.failProgress {
		h.failProgress = false
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("progress unavailable"))
	}
	ep := h.endpoints
	h.mu.Unlock()
	if len(q.Proposals) == 0 {
		return connect.NewResponse(&v1.SaveProgressResponse{HistoryRev: q.HistoryRev}), nil
	}
	if ep == nil {
		ep = h
	}
	response, err := ep.Register(ctx, connect.NewRequest(&v1.RegisterRequest{TurnId: q.TurnId, Epoch: q.Epoch, RegistrationId: q.RegistrationId, Versions: q.Versions, Proposals: q.Proposals}))
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.registered = response.Msg.Actions
	h.mu.Unlock()
	return connect.NewResponse(&v1.SaveProgressResponse{HistoryRev: q.HistoryRev, Actions: response.Msg.Actions}), nil
}

func (h *planHost) RequestApproval(_ context.Context, req *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, p := range req.Msg.Proposals {
		if !proto.Equal(p, h.registered[i].Proposal) {
			h.t.Error("approval altered proposal")
		}
	}
	return connect.NewResponse(&v1.RegisterResponse{Actions: h.registered}), nil
}

func (h *planHost) AdoptFollowUps(_ context.Context, req *connect.Request[v1.AdoptFollowUpsRequest]) (*connect.Response[v1.AdoptFollowUpsResponse], error) {
	h.mu.Lock()
	h.adoptions = append(h.adoptions, req.Msg)
	adopt := h.adopt
	h.mu.Unlock()
	if adopt != nil {
		result, err := adopt(req.Msg)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(result), nil
	}
	return connect.NewResponse(&v1.AdoptFollowUpsResponse{Messages: []*v1.ModelMessage{{Id: "u2", Role: "user", Content: "change"}}}), nil
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out awaiting transition")
	}
}

func (h *planHost) Acquire(_ context.Context, r *connect.Request[v1.AcquireRequest]) (*connect.Response[v1.AcquireResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(r.Msg.Capabilities, "actions.v1") {
		h.t.Error("worker did not negotiate actions")
	}
	h.acquisitions++
	input := &v1.AcquireResponse{TurnId: "op1", OperationId: "op1", UserId: "owner", AssistantMessageId: "a", UserMessageId: "u", TopicId: "topic", AgentId: "agent", AcceptedSeq: uint64(1 + len(h.commands)), Epoch: r.Msg.Epoch, HistoryRev: 3 + h.edits, Plan: proto.CloneOf(h.plan), Messages: []*v1.ModelMessage{{Id: "u", Role: "user", Content: "task"}}}
	input.Messages = append(slices.Clone(h.history), input.Messages...)
	if h.baseline != nil {
		input.Baseline, input.Messages, input.CoveredIds = h.baseline.Digest, h.baseline.Messages, h.baseline.CoveredIds
	}
	if h.viewer != "" {
		input.ViewScope, input.ViewerUserId = "visitor", proto.String(h.viewer)
	}
	if h.waiting != nil {
		input.Recovery = proto.CloneOf(h.waiting)
		input.Recovery.Actions = []*v1.Action{proto.CloneOf(h.action)}
		input.Recovery.Commands = h.commands[min(len(h.commands), int(h.waiting.LastApplied)-1):]
	}
	return connect.NewResponse(input), nil
}

func (h *planHost) Sync(_ context.Context, r *connect.Request[v1.SyncRequest]) (*connect.Response[v1.SyncResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r.Msg.WorkerId == "" || r.Msg.HistoryRev < 3 || r.Msg.HistoryRev > 3+h.edits || r.Msg.Epoch == 0 {
		h.t.Error("bad sync identity")
	}
	if h.syncHook != nil {
		if res, err := h.syncHook(); res != nil || err != nil {
			if err != nil {
				return nil, err
			}
			return connect.NewResponse(res), nil
		}
	}
	res := &v1.SyncResponse{HistoryRev: 3 + h.edits, AcceptedSeq: uint64(len(h.commands) + 1), Commands: h.commands[min(len(h.commands), int(r.Msg.LastApplied)-1):]}
	if !proto.Equal(r.Msg.Versions, h.plan.Versions) {
		res.Plan = proto.CloneOf(h.plan)
	}
	if h.baseline != nil && r.Msg.Baseline != "" && r.Msg.Baseline != h.baseline.Digest {
		res.History, _ = wire.Marshal(h.baseline)
	}
	return connect.NewResponse(res), nil
}

func (h *planHost) Park(_ context.Context, r *connect.Request[v1.ParkRequest]) (*connect.Response[v1.ParkResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiting = r.Msg.Recovery
	if h.waiting.LastApplied != r.Msg.SeenSeq || !bytes.Equal(h.waiting.Digest, sum(h.waiting.Checkpoint)) || len(r.Msg.WaitFor) != 1 || r.Msg.WaitFor[0] != h.action.Proposal.ActionId {
		h.t.Error("missing park state")
	}
	close(h.parked)
	return connect.NewResponse(&v1.ParkResponse{Parked: true, AcceptedSeq: r.Msg.SeenSeq}), nil
}

func (h *planHost) Commit(_ context.Context, r *connect.Request[v1.CommitRequest]) (*connect.Response[v1.CommitResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	b, err := wire.Marshal(r.Msg.GetResult())
	if err != nil || r.Msg.HistoryRev != 3+h.edits || !bytes.Equal(r.Msg.Digest, sum(b)) || r.Msg.GetResult().CauseId != "origin" {
		h.t.Error("invalid commit")
	}
	h.rawCommits = append(h.rawCommits, r.Msg)
	h.submitted = append(h.submitted, h.rebuild(r.Msg))
	if len(h.submitted) == 1 {
		switch h.scenario {
		case "lost":
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost commit reply"))
		case "conflict":
			h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "command", Kind: "followUps"}, &v1.Command{Seq: 3, CommandId: "switch", Kind: "switch", Model: "other", Provider: "p2"})
			h.plan.Route.Model, h.plan.Route.Provider, h.plan.Route.RouteRef, h.plan.Versions.Route = "other", "p2", "new", 2
			return nil, connect.NewError(connect.CodeAborted, errors.New("INBOX_AHEAD"))
		}
	}
	close(h.done)
	return connect.NewResponse(&v1.CommitResponse{CommittedRevision: 4, FinalEventId: "final"}), nil
}

func (h *planHost) StreamModel(ctx context.Context, r *connect.Request[v1.StreamModelRequest], s *connect.ServerStream[v1.StreamModelResponse]) error {
	q := r.Msg
	h.mu.Lock()
	h.input = append(h.input, q)
	count := len(h.input)
	if len(h.input) == 1 {
		close(h.first)
	}
	h.mu.Unlock()
	if q.PlanDigest == "" || q.Plan.Route.Model != q.Model || q.IterationNo == 0 {
		h.t.Error("invalid model plan")
	}
	if h.provider != nil {
		if frame := h.provider(count, q); frame != nil {
			frame.Seq, frame.AttemptId = 1, q.AttemptId
			return s.Send(frame)
		}
	}
	if h.scenario == "stop" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			h.t.Error("stop did not cancel provider")
		}
	}
	if h.scenario == "tool" && q.BaseDigest != "" {
		return s.Send(&v1.StreamModelResponse{Seq: 1, AttemptId: q.AttemptId, Complete: true, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "not_sent", ErrorClass: "cache_miss"}})
	}
	out := &v1.StreamModelResponse{Seq: 1, AttemptId: q.AttemptId, TextDelta: "answer", FinishReason: "stop", Complete: true, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent", RequestJson: `{"model":"model","messages":[{"role":"user","content":"task"}]}`}}
	if (h.scenario == "tool" || h.scenario == "approval") && q.IterationNo == 1 {
		out.TextDelta, out.FinishReason = "", "tool_calls"
		out.ToolCalls = []*v1.ToolCall{{Name: "lookup", Id: "call", ArgumentsJson: `{"n":1}`}}
	}
	if err := s.Send(out); err != nil {
		return err
	}
	return s.Send(&v1.StreamModelResponse{Seq: 2, AttemptId: q.AttemptId, Usage: &v1.TokenUsage{TotalTokens: proto.Uint64(30), InputTokens: proto.Uint64(22), OutputTokens: proto.Uint64(8)}})
}

func (h *planHost) Register(_ context.Context, r *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := r.Msg.Proposals[0]
	if p.DefinitionVersion != 7 || !bytes.Equal(p.ArgsDigest, sum([]byte(p.Call.ArgumentsJson))) || p.IterationNo != 1 {
		h.t.Error("unbound proposal")
	}
	h.action = &v1.Action{Proposal: p, Version: 1, Status: "approved", Executor: "adapter", WaitInTurn: true}
	if h.scenario == "approval" {
		h.action.Status = "pending"
	}
	return connect.NewResponse(&v1.RegisterResponse{Actions: []*v1.Action{proto.CloneOf(h.action)}}), nil
}

func (h *planHost) Claim(_ context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.grants++
	if r.Msg.DispatchId != h.action.Proposal.DispatchId || h.action.Status != "approved" || h.action.Version != r.Msg.Version || h.grants > 1 {
		h.t.Error("unauthorized or duplicate grant")
	}
	h.action.Version++
	h.action.Status = "claimed"
	return connect.NewResponse(&v1.ClaimResponse{Action: proto.CloneOf(h.action), DispatchId: h.action.Proposal.DispatchId, Grant: "secret-grant", ExpiresAtMs: h.action.Proposal.DeadlineMs}), nil
}

func (h *planHost) InvokeTool(_ context.Context, r *connect.Request[v1.InvokeToolRequest], s *connect.ServerStream[v1.InvokeToolResponse]) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.invoked++
	if r.Msg.Grant != "secret-grant" || h.invoked > 1 {
		h.t.Error("unauthorized or duplicate invoke")
	}
	raw := `{"success":true,"content":"ok"}`
	now := time.Now().UnixMilli()
	return s.Send(&v1.InvokeToolResponse{DispatchId: r.Msg.DispatchId, Seq: 1, Complete: true, Receipt: &v1.Receipt{ActionId: r.Msg.ActionId, DispatchId: r.Msg.DispatchId, ReceiptId: "receipt", Status: "completed", ResultJson: raw, ResultDigest: sum([]byte(raw)), StartedAtMs: now, FinishedAtMs: now}})
}

func (h *planHost) RecordReceipt(_ context.Context, r *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failReceipt {
		h.failReceipt = false
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("receipt unavailable"))
	}
	if h.action.Receipt != nil {
		if !proto.Equal(h.action.Receipt, r.Msg.Receipt) {
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("result conflict"))
		}
		return connect.NewResponse(&v1.RecordReceiptResponse{Version: h.action.Version, Duplicate: true}), nil
	}
	h.action.Status, h.action.Receipt = "completed", r.Msg.Receipt
	h.action.Version++
	seq := uint64(len(h.commands) + 2)
	h.commands = append(h.commands, &v1.Command{CommandId: "receipt", Seq: seq, Action: proto.CloneOf(h.action), Kind: "receipt"})
	return connect.NewResponse(&v1.RecordReceiptResponse{Version: h.action.Version, AcceptedSeq: seq}), nil
}

func TestPlanTransitions(t *testing.T) {
	for _, scenario := range []string{"lost", "tool", "approval", "conflict", "stop"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			h, svc, wake := newPlanHost(t, scenario)
			wake(1)
			await(t, h.first)
			if scenario == "stop" {
				h.mu.Lock()
				h.commands = []*v1.Command{{Seq: 2, Kind: "stop", CommandId: "stop"}}
				h.mu.Unlock()
				wake(2)
			}
			if scenario == "approval" {
				await(t, h.parked)
				h.mu.Lock()
				if h.grants > 0 || h.invoked > 0 {
					t.Error("action was sent before approval")
				}
				h.action.Status = "approved"
				h.action.Version++
				h.commands = []*v1.Command{{Seq: 2, Kind: "decision", CommandId: "approve", Action: proto.CloneOf(h.action)}}
				h.mu.Unlock()
				wake(2)
			}
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			last := h.submitted[len(h.submitted)-1]
			output := last.GetResult()
			if len(h.traces) == 0 {
				t.Fatal("missing diagnostic steps")
			}
			if scenario != "stop" && (output.OutputText != "answer" || output.Usage.GetTotalTokens() != 30 || !strings.Contains(output.ContextJson, `"input":22`)) {
				t.Error("did not consume usage tail", output)
			}
			switch scenario {
			case "tool", "approval":
				if h.invoked != 1 || len(output.Runs) != 2 || len(output.Runs[1].Inputs) != 1 || output.Runs[1].Inputs[0].ToolCallId != "call" || len(h.traces) != 3 {
					t.Fatal("tool chain", output)
				}
				assertToolIterations(t, h, output)
				if scenario == "tool" && (len(h.input) != 3 || h.input[1].BaseDigest == "" || h.input[1].AttemptId != h.input[2].AttemptId || len(h.input[2].Messages) != 3) {
					t.Error("cache miss did not retry full input before dispatch")
				}
				if scenario == "approval" && (last.Epoch != 2 || last.SeenSeq != 3) {
					t.Error("park recovery did not advance epoch and inbox")
				}
			case "conflict":
				if len(h.input) != 2 || h.input[1].Model != "other" || last.SeenSeq != 3 || output.Runs[1].Inputs[0].Content != "change" || h.submitted[0].CommitId == last.CommitId {
					t.Error("did not apply steer/switch to next attempt")
				}
			case "lost":
				if len(h.input) != 1 || len(h.submitted) != 2 || !proto.Equal(h.submitted[0], last) {
					t.Error("commit retry changed execution")
				}
			case "stop":
				if output.FinishReason != "stopped" || last.SeenSeq != 2 {
					t.Error("stop failed")
				}
			}
			if svc.active.Load() > 1 {
				t.Error("duplicate owner")
			}
		})
	}
}

// The production host reads previously acknowledged exchanges from its
// business rows. Reconstruct the same result for end-to-end assertions.
func (h *planHost) rebuild(raw *v1.CommitRequest) *v1.CommitRequest {
	copy := proto.CloneOf(raw)
	result := copy.GetResult()
	if len(result.Runs) == 0 {
		return copy
	}
	byIteration := map[uint32]*v1.RunRecord{}
	byAction := map[string]*v1.Action{}
	var ordered []string
	for _, q := range h.progress {
		if q.Run != nil {
			byIteration[q.Run.IterationNo] = q.Run
		}
		for _, a := range q.Actions {
			if byAction[a.Proposal.ActionId] == nil {
				ordered = append(ordered, a.Proposal.ActionId)
			}
			byAction[a.Proposal.ActionId] = a
		}
	}
	for _, r := range result.Runs {
		byIteration[r.IterationNo] = r
	}
	for _, a := range result.Actions {
		if byAction[a.Proposal.ActionId] == nil {
			ordered = append(ordered, a.Proposal.ActionId)
		}
		byAction[a.Proposal.ActionId] = a
	}
	result.Runs = nil
	result.Actions = nil
	for i := 1; i <= len(byIteration); i++ {
		if byIteration[uint32(i)] == nil {
			h.t.Error("noncontiguous business history")
			continue
		}
		result.Runs = append(result.Runs, byIteration[uint32(i)])
	}
	for _, id := range ordered {
		result.Actions = append(result.Actions, byAction[id])
	}
	return copy
}
