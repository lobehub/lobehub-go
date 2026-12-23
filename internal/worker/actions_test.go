package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type parallelHost struct {
	*planHost
	byID     map[string]*v1.Action
	finished []string
	release  chan struct{}
}

func (h *parallelHost) Register(_ context.Context, r *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out v1.RegisterResponse
	for _, p := range r.Msg.Proposals {
		if h.byID[p.ActionId] != nil {
			h.t.Error("duplicate registration")
		}
		a := &v1.Action{Proposal: p, Version: 1, Executor: "adapter", Status: "approved", WaitInTurn: true}
		if h.scenario == "capped" {
			a.Status = "limited"
		}
		if h.scenario == "pending" || h.scenario == "midstream" {
			a.Status = "pending"
			a.WaitInTurn = false
			h.action = a
		}
		h.byID[p.ActionId] = a
		out.Actions = append(out.Actions, proto.CloneOf(a))
	}
	return connect.NewResponse(&out), nil
}

func (h *parallelHost) Claim(_ context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := h.byID[r.Msg.ActionId]
	h.grants++
	if a.Status != "approved" || a.Version != r.Msg.Version || r.Msg.ClaimId != "claim-"+a.Proposal.DispatchId {
		h.t.Error("unsafe grant")
	}
	if a.Proposal.Call.Id == "write" && len(h.finished) != 2 {
		h.t.Error("write ran prematurely")
	}
	a.Status = "claimed"
	a.Version++
	return connect.NewResponse(&v1.ClaimResponse{Grant: "secret-grant", Action: proto.CloneOf(a), DispatchId: a.Proposal.DispatchId, ExpiresAtMs: a.Proposal.DeadlineMs}), nil
}

func (h *parallelHost) InvokeTool(ctx context.Context, r *connect.Request[v1.InvokeToolRequest], stream *connect.ServerStream[v1.InvokeToolResponse]) error {
	h.mu.Lock()
	h.invoked++
	q := r.Msg
	if h.byID[q.ActionId].Status != "claimed" {
		h.t.Error("invoked before grant")
	}
	if h.scenario == "parallel" && len(h.byID) != 3 {
		h.t.Error("partial registration")
	}
	h.mu.Unlock()
	if h.scenario == "parallel" && q.Call.Id == "a" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-h.release:
		case <-time.After(3 * time.Second):
			h.t.Error("independent calls serialized")
		}
	}
	stamp := time.Now().UnixMilli()
	body := fmt.Sprintf(`{"content":"%s"}`, q.Call.Id)
	if h.scenario == "stalled" {
		body = `{"content":"unchanged"}`
	}
	receipt := &v1.Receipt{ReceiptId: "rcpt-" + q.ActionId, ActionId: q.ActionId, DispatchId: q.DispatchId, Status: "completed", StartedAtMs: stamp, FinishedAtMs: stamp, ResultJson: body, ResultDigest: sum([]byte(body))}
	persisted := h.scenario == "persisted" || h.scenario == "wrong-proof" || h.scenario == "no-proof"
	if persisted && h.scenario != "no-proof" {
		if _, err := h.RecordReceipt(ctx, connect.NewRequest(&v1.RecordReceiptRequest{
			ActionId: q.ActionId, Receipt: proto.CloneOf(receipt), Grant: q.Grant,
		})); err != nil {
			return err
		}
	}
	if h.scenario == "no-proof" {
		receipt.ResultDigest = nil
	}
	if h.scenario == "wrong-proof" {
		receipt.ResultJson = "{}"
		receipt.ResultDigest = sum([]byte(receipt.ResultJson))
	}
	return stream.Send(&v1.InvokeToolResponse{Seq: 1, DispatchId: q.DispatchId, Complete: true, Accepted: true, Receipt: receipt})
}

func (h *parallelHost) RecordReceipt(_ context.Context, r *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a := h.byID[r.Msg.ActionId]
	if a.Receipt != nil {
		if !proto.Equal(a.Receipt, r.Msg.Receipt) {
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("receipt conflict"))
		}
		return connect.NewResponse(&v1.RecordReceiptResponse{Version: a.Version, Duplicate: true}), nil
	}
	if a.Status != "claimed" || r.Msg.Grant != "secret-grant" {
		h.t.Error("invalid receipt")
	}
	a.Status = "completed"
	a.Version++
	a.Receipt = r.Msg.Receipt
	id := a.Proposal.Call.Id
	h.finished = append(h.finished, id)
	if h.scenario == "parallel" && id == "b" {
		close(h.release)
	}
	seq := uint64(2 + len(h.commands))
	h.commands = append(h.commands, &v1.Command{CommandId: "inbox-" + r.Msg.ActionId, Kind: "receipt", Seq: seq, Action: proto.CloneOf(a)})
	return connect.NewResponse(&v1.RecordReceiptResponse{AcceptedSeq: seq, Version: a.Version}), nil
}

func fakeCall(id string) *v1.ToolCall {
	return &v1.ToolCall{Id: id, Name: "lookup", ArgumentsJson: `{"q":"one"}`}
}
func makeCalls(q *v1.StreamModelRequest, calls ...*v1.ToolCall) *v1.StreamModelResponse {
	return &v1.StreamModelResponse{Complete: true, FinishReason: "tool_calls", ToolCalls: calls, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
}

func TestToolGroups(t *testing.T) {
	for _, scenario := range []string{"parallel", "invalid", "pending", "midstream", "same-id", "stalled", "limited", "capped", "burst", "persisted", "no-proof", "wrong-proof"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			group := &parallelHost{byID: map[string]*v1.Action{}, release: make(chan struct{})}
			h, _, wake := newPlanHost(t, scenario, func(ph *planHost) testEndpoints {
				group.planHost = ph
				ph.plan.Budget.MaxParallel = 4
				switch scenario {
				case "limited":
					ph.plan.Budget.MaxRuns = 1
				case "stalled":
					ph.plan.Budget.MaxRuns = 40
				}
				ph.plan.Tools[0].ApprovalRequired = scenario == "pending" || scenario == "midstream"
				write := proto.CloneOf(ph.plan.Tools[0])
				write.ReadOnly = false
				write.Name = "write"
				ph.plan.Tools = append(ph.plan.Tools, write)
				return group
			})
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				switch scenario {
				case "parallel":
					if i == 1 {
						w := fakeCall("write")
						w.Name = "write"
						w.DependsOn = []string{"a", "b"}
						return makeCalls(q, fakeCall("a"), fakeCall("b"), w)
					}
				case "invalid":
					return makeCalls(q, fakeCall("a"), fakeCall("a"))
				case "persisted", "no-proof", "wrong-proof":
					if i == 1 {
						return makeCalls(q, fakeCall("one"))
					}
				case "pending":
					if i <= 2 {
						return makeCalls(q, fakeCall(fmt.Sprint(i)))
					}
				case "same-id":
					if i <= 2 {
						return makeCalls(q, fakeCall("same"))
					}
				case "capped":
					c := fakeCall(fmt.Sprint(i))
					c.ArgumentsJson = fmt.Sprintf(`{"q":"rephrase %d"}`, i)
					return makeCalls(q, c)
				case "burst":
					if i == 1 {
						var many []*v1.ToolCall
						for j := range 51 {
							c := fakeCall(fmt.Sprint(j))
							c.Index = uint32(j)
							many = append(many, c)
						}
						return makeCalls(q, many...)
					}
				case "stalled", "limited":
					return makeCalls(q, fakeCall(fmt.Sprint(i)))
				case "midstream":
					if i == 1 {
						return makeCalls(q, fakeCall("pending"))
					}
					if i == 2 {
						h.mu.Lock()
						h.action.Version++
						h.action.Status = "approved"
						h.commands = []*v1.Command{{Seq: 2, CommandId: "decision", Kind: "decision", Action: proto.CloneOf(h.action)}}
						h.mu.Unlock()
						wake(2)
						time.Sleep(160 * time.Millisecond)
					}
				}
				return nil
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			switch scenario {
			case "parallel":
				if !slices.Equal(group.finished, []string{"b", "a", "write"}) || len(result.Runs) != 2 {
					t.Fatal(group.finished, result.FinishReason)
				}
				for i, id := range []string{"a", "b", "write"} {
					if result.Runs[1].Inputs[i].ToolCallId != id {
						t.Error("wrong model order")
					}
				}
			case "invalid":
				if h.invoked != 0 || len(group.byID) > 0 || result.FinishReason != "invalid_tool" {
					t.Fatal("ambiguous group executed")
				}
			case "pending":
				if len(group.byID) != 2 || h.invoked != 0 || len(result.Runs) != 3 || result.Runs[2].Inputs[0].ToolCallId != "2" || !strings.Contains(result.Runs[2].Inputs[0].Content, "pending_approval") {
					t.Fatal("lost pending identity", len(group.byID), len(result.Runs))
				}
			case "same-id":
				if len(result.Runs) != 3 || len(group.byID) != 2 || result.Runs[2].Inputs[0].Role != "tool" {
					t.Fatal("ID from prior attempt captured new call")
				}
			case "midstream":
				if h.invoked != 1 || len(result.Runs) != 3 || h.submitted[0].SeenSeq != 3 || result.Runs[2].Inputs[0].Role != "user" {
					t.Fatal("decision lost", h.invoked, len(result.Runs))
				}
			case "burst":
				if h.invoked != 0 || len(group.byID) != 0 || result.FinishReason != "tool_call_repeat_limit" || len(result.Runs) != 1 {
					t.Fatal("registered oversized group", h.invoked, len(group.byID), result.FinishReason)
				}
			case "capped":
				if h.invoked != 0 || len(result.Runs) != 3 || result.FinishReason != "tool_call_repeat_limit" || len(result.Runs[1].Inputs) == 0 || !strings.Contains(result.Runs[1].Inputs[0].Content, "call limit") {
					t.Fatal("did not explain or stop exhausted calls", h.invoked, len(result.Runs), result.FinishReason)
				}
			case "persisted":
				if h.invoked != 1 || len(group.finished) != 1 || len(result.Runs) != 2 || result.Runs[1].Inputs[0].ToolCallId != "one" {
					t.Fatal("lost durable adapter receipt", h.invoked, group.finished, len(result.Runs))
				}
			case "no-proof", "wrong-proof":
				if h.invoked != 1 || len(result.Runs) != 1 || result.FinishReason != "action_rejected" || (scenario == "no-proof" && len(group.finished) != 0) {
					t.Fatal("unconfirmed acknowledgement reached next model", h.invoked, group.finished, result.FinishReason)
				}
			case "limited":
				// The closing answer reports the last tool and starts no other.
				if h.invoked != 1 || len(group.byID) != 1 || result.FinishReason != "max_steps" || result.ErrorMessage != "" || len(result.Runs) != 2 {
					t.Fatal("last step did not finish its tool", h.invoked, len(group.byID), result.FinishReason, result.ErrorMessage)
				}
			case "stalled":
				if h.invoked != 20 || result.FinishReason != "tool_call_repeat_limit" || result.ErrorMessage != "" || len(result.Actions) != 20 || len(result.Runs) != 20 {
					t.Fatal("runaway tools", h.invoked, result.FinishReason)
				}
			}
		})
	}
}

// A call that cannot be claimed must not take down the one already running.
func TestFailedClaimKeepsRunningTools(t *testing.T) {
	for name, code := range map[string]connect.Code{"fault": connect.CodeUnavailable, "refused": connect.CodePermissionDenied} {
		t.Run(name, func(t *testing.T) {
			h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
				if round > 1 {
					return nil
				}
				return []*v1.ToolCall{toolCall("lookup", "slow", `{}`), toolCall("lookup", "next", `{}`)}
			})
			failed, cancelled := false, false
			h.claim = func(a *v1.Action) error {
				if a.Proposal.Call.Id == "next" && !failed {
					failed = true
					return connect.NewError(code, errors.New("claim failed"))
				}
				return nil
			}
			h.tool = func(ctx context.Context, call string) {
				if call != "slow" {
					return
				}
				select {
				case <-ctx.Done():
					h.mu.Lock()
					cancelled = true
					h.mu.Unlock()
				case <-time.After(400 * time.Millisecond):
				}
			}
			send(1)
			result := h.result(t)
			want := []string{"tool:slow:slow done", "tool:next:next done"}
			if code == connect.CodePermissionDenied {
				want[1] = "tool:next:" + changedContent
			}
			if !failed || cancelled || result.ErrorMessage != "" || len(result.Runs) != 2 {
				t.Fatal("a failed claim cancelled the running tool", failed, cancelled, result.FinishReason, len(result.Runs))
			}
			if got := contents(result.Runs[1].Inputs); !slices.Equal(got, want) {
				t.Fatal("wrong results", got)
			}
		})
	}
}
