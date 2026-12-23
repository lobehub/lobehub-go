package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func waitPhase(t *testing.T, s *Service, want phase) {
	t.Helper()
	for deadline := time.Now().Add(6 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		state, err := s.store.inspect(t.Context(), &v1.InspectRequest{TurnId: wake().TurnId})
		if err != nil {
			t.Fatal(err)
		}
		if state.Phase == string(want) {
			return
		}
	}
	t.Fatalf("phase %s not reached", want)
}

func TestAdoptFollowUpsBeforeSealing(t *testing.T) {
	for _, scenario := range []string{"absent", "child", "while-final", "lost-adoption", "interrupt"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			h, _, send := newPlanHost(t, scenario)
			if scenario == "child" {
				h.plan.Budget.ParentTurn = "parent"
			}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i == 1 && scenario != "absent" && scenario != "child" {
					h.mu.Lock()
					h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "first", Kind: "followUps"})
					h.mu.Unlock()
					send(2)
				}
				return nil
			}
			h.adopt = func(q *v1.AdoptFollowUpsRequest) (*v1.AdoptFollowUpsResponse, error) {
				h.mu.Lock()
				first := len(h.adoptions) == 1
				if len(h.progress) == 0 || h.progress[0].Run.GetResponse().GetContent() != "answer" {
					t.Error("adopted before saving previous answer")
				}
				h.mu.Unlock()
				if scenario == "child" {
					return &v1.AdoptFollowUpsResponse{}, nil
				}
				if scenario == "interrupt" {
					return &v1.AdoptFollowUpsResponse{Interrupt: true}, nil
				}
				if scenario == "lost-adoption" && first {
					h.mu.Lock()
					h.commands = append(h.commands, &v1.Command{Seq: 3, CommandId: "second", Kind: "followUps"})
					h.mu.Unlock()
					send(3)
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("ack lost"))
				}
				id, content := "steer-1", "first"
				if q.SeenSeq == 3 {
					id, content = "steer-2", "second"
				}
				return &v1.AdoptFollowUpsResponse{Messages: []*v1.ModelMessage{{Id: id, Role: "user", Content: content}}}, nil
			}
			send(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[len(h.submitted)-1].GetResult()
			if result.ErrorMessage != "" {
				t.Fatal("follow-up failed", result.FinishReason)
			}
			switch scenario {
			case "absent":
				if len(h.progress) != 0 || len(h.adoptions) != 0 || len(result.Runs) != 1 {
					t.Fatal("extra host calls without notification")
				}
			case "child":
				if len(h.adoptions) != 1 || h.adoptions[0].SeenSeq != 1 || h.adoptions[0].IterationNo != 2 || len(result.Runs) != 1 {
					t.Fatal("child omitted final instruction check")
				}
			case "interrupt":
				if result.FinishReason != "queued_message_interrupt" || len(result.Runs) != 1 || len(h.input) != 1 {
					t.Fatal("early end started another model")
				}
			default:
				if len(result.Runs) != 2 || result.Runs[0].Response.Content != "answer" {
					t.Fatal("prior answer lost", len(result.Runs))
				}
				run := result.Runs[1]
				if len(run.Adopted) == 0 || len(run.Inputs) != len(run.Adopted) || run.Adopted[0].Id != "steer-1" || run.Inputs[0].Content != "first" {
					t.Fatal("steer not appended after prior answer")
				}
				if scenario == "lost-adoption" {
					if len(run.Adopted) != 2 || run.Adopted[1].Id != "steer-2" || len(h.adoptions) != 3 || h.adoptions[0].IterationNo != h.adoptions[1].IterationNo || h.adoptions[0].SeenSeq != h.adoptions[1].SeenSeq || h.adoptions[1].Epoch <= h.adoptions[0].Epoch || h.adoptions[2].SeenSeq != 3 {
						t.Fatal("adoption lost replay cursor", h.adoptions)
					}
				} else if len(h.adoptions) != 1 || len(run.Adopted) != 1 {
					t.Fatal("duplicate adoption")
				}
			}
		})
	}
}

func TestFollowUpDoesNotWakeParkedApproval(t *testing.T) {
	h, s, send := newPlanHost(t, "approval")
	send(1)
	await(t, h.parked)
	waitPhase(t, s, parked)
	h.mu.Lock()
	h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "steer", Kind: "followUps"})
	h.mu.Unlock()
	send(2)
	state, err := s.store.inspect(t.Context(), &v1.InspectRequest{TurnId: "op1"})
	if err != nil || state.Phase != "parked" || state.SeenSeq != 1 || state.AcceptedSeq != 2 {
		t.Fatal("notification changed eligibility", err)
	}
	h.mu.Lock()
	if len(h.adoptions) != 0 || h.acquisitions != 1 {
		t.Fatal("adopted while parked")
	}
	h.action.Status = "approved"
	h.action.Version++
	h.commands = append(h.commands, &v1.Command{Seq: 3, Kind: "decision", CommandId: "approve", Action: proto.CloneOf(h.action)})
	h.mu.Unlock()
	send(3)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.submitted[0].GetResult()
	if h.acquisitions != 2 || len(h.adoptions) != 1 || len(out.Runs) != 2 || h.invoked != 1 {
		t.Fatal("unexpected execution count")
	}
	inputs := out.Runs[1].Inputs
	if len(inputs) != 2 || inputs[0].Role != "tool" || inputs[0].Content != "ok" || inputs[1].Content != "change" || inputs[1].Role != "user" {
		t.Fatal("tool and follow-up order")
	}
}

func TestResultAndProgressRetryWithoutSideEffectReplay(t *testing.T) {
	for _, failure := range []string{"receipt", "progress"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			h, svc, send := newPlanHost(t, "tool")
			h.failReceipt, h.failProgress = failure == "receipt", failure == "progress"
			send(1)
			await(t, h.done)
			waitPhase(t, svc, "done")
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			// A receipt that is refused for a moment can be saved again by the
			// same owner. A failed registration still has to be acquired again.
			if h.failReceipt || h.failProgress || failure == "progress" && h.acquisitions != 2 || h.acquisitions > 2 || h.grants != 1 || h.invoked != 1 || len(result.Runs) != 2 || result.Runs[1].Inputs[0].Content != "ok" {
				t.Fatal("replayed tool instead of persisting its result")
			}
			if failure == "progress" && (len(h.progress) != 2 || h.progress[0].RegistrationId != h.progress[1].RegistrationId || !proto.Equal(h.progress[0].Run, h.progress[1].Run)) {
				t.Fatal("changed registration during retry")
			}
			page, err := svc.store.inspect(t.Context(), &v1.InspectRequest{TurnId: "op1", AfterSeq: 1, Limit: 16})
			if err != nil || page.SeenSeq != 2 || page.AcceptedSeq != 2 || len(page.Commands) != 1 || page.Commands[0].Action.Receipt.ResultJson != h.action.Receipt.ResultJson {
				t.Fatal("missing ordered receipt", err)
			}
			if strings.Contains(page.Commands[0].String(), "secret-grant") {
				t.Fatal("persisted tool grant")
			}
		})
	}
}

func TestDecisionFromPriorTurnDuringFinalAnswer(t *testing.T) {
	for _, status := range []string{"approved", "rejected", "expired"} {
		t.Run(status, func(t *testing.T) {
			t.Parallel()
			h, _, send := newPlanHost(t, status)
			h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if n > 1 {
					return nil
				}
				p := &v1.Proposal{ActionId: "prior-a", DispatchId: "prior-d", OwnerTurn: "op1", OriginTurn: "prior", Call: &v1.ToolCall{Name: "lookup", Id: "old-call", ArgumentsJson: "{}"}, ArgsDigest: sum([]byte("{}")), Target: "test", DefinitionVersion: 7, IterationNo: 1, AttemptId: "old-attempt", DeadlineMs: time.Now().Add(time.Minute).UnixMilli()}
				h.mu.Lock()
				h.action = &v1.Action{Proposal: p, Version: 2, Status: status, Executor: "adapter"}
				h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "decision", Kind: "decision", Action: proto.CloneOf(h.action)})
				h.mu.Unlock()
				send(2)
				if status == "approved" {
					for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
						h.mu.Lock()
						invoked := h.invoked
						h.mu.Unlock()
						if invoked == 1 {
							return nil
						}
					}
					t.Error("approval waited for the model to finish")
				}
				return nil
			}
			send(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			if status != "approved" {
				if h.invoked != 0 || len(result.Runs) != 1 {
					t.Fatal("refusal started a model or tool", h.invoked, len(result.Runs))
				}
				return
			}
			if h.invoked != 1 || len(result.Runs) != 2 || len(result.Runs[1].Inputs) != 1 {
				t.Fatal("late decision lost")
			}
			msg := result.Runs[1].Inputs[0]
			if msg.Role != "user" || msg.ToolCallId != "" || msg.Content != "Tool update for lookup (old-call): ok" {
				t.Fatal("orphan tool result", msg.Role)
			}
		})
	}
}

func TestMediaAndAttemptLedger(t *testing.T) {
	h, svc, send := newPlanHost(t, "media")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		return &v1.StreamModelResponse{Complete: true, FinishReason: "stop", FileIds: []string{"file-1"}, MetadataJson: `{"isMultimodal":true,"promptCache":12}`, SearchJson: `{"citations":["source"]}`, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
	}
	send(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.submitted[0].GetResult()
	if out.FinishReason != "stop" || out.ErrorMessage != "" || len(out.Runs) != 1 {
		t.Fatal("empty text discarded successful generated media", out.FinishReason)
	}
	run := out.Runs[0]
	redisKey := svc.store.keys("op1")[0]
	fields, err := svc.store.db.HMGet(t.Context(), redisKey, "attempt:"+run.AttemptId, "first:"+run.AttemptId, "result:"+run.AttemptId).Result()
	if err != nil || fields[0] != run.RequestKey+"\n"+run.Digest || fields[1] == nil || fields[2] == nil {
		t.Fatal("attempt missing registration, arrival or result", err)
	}
	var saved v1.RunRecord
	if err = proto.Unmarshal([]byte(fields[2].(string)), &saved); err != nil || len(saved.FileIds) != 1 || saved.FileIds[0] != "file-1" || saved.MetadataJson != run.MetadataJson || saved.SearchJson != run.SearchJson || !json.Valid([]byte(run.ContextAccountingJson)) || saved.ContextAccountingJson != run.ContextAccountingJson {
		t.Fatal("attempt metadata lost", err)
	}
}

func TestToolProjectionAndUsage(t *testing.T) {
	p := &v1.Proposal{ActionId: "b7", Call: &v1.ToolCall{Name: "read"}}
	pending, _ := actionOutput(&v1.Action{Status: "pending", Proposal: p})
	if pending != `{"actionId":"b7","state":"pending_approval","executed":false,"instruction":"可继续独立工作，等待本动作的后续通知。"}` {
		t.Fatal(pending)
	}
	a := &v1.Action{Proposal: p, Status: "failed", Receipt: &v1.Receipt{StartedAtMs: 10, FinishedAtMs: 42, Status: "failed", ResultJson: `{"success":false,"error":"hidden","content":"visible","state":{"internal":"hidden","images":[{"url":"file:one","mediaType":"image/png","secret":"hidden"}]}}`}}
	body, parts := actionOutput(a)
	if body != "visible" || len(parts) != 1 || parts[0].Kind != "tool-image" || parts[0].Text != `{"url":"file:one","mediaType":"image/png"}` {
		t.Fatal("leaked raw receipt or dropped media")
	}
	if usage := toolUsage([]*v1.Action{a}); usage != `{"byTool":[{"name":"read","calls":1,"errors":1,"totalTimeMs":32}],"totalCalls":1,"totalTimeMs":32}` {
		t.Fatal(usage)
	}
	a.Receipt.ResultJson = `{"success":true,"content":"","state":{"internal":"hidden"}}`
	if body, parts = actionOutput(a); body != "" || len(parts) > 0 {
		t.Fatal("empty success lost")
	}
}

func TestNoReplayAfterDispatchedCrash(t *testing.T) {
	host, cfg, _ := fixture(t)
	owner := testScheduler(t, cfg)
	q := wake()
	if err := owner.store.start(t.Context(), q, dispatchPlan(), "input"); err != nil {
		t.Fatal(err)
	}
	j, err := owner.store.next(nil)
	if err != nil || j == nil {
		t.Fatal(err)
	}
	response, err := host.Acquire(context.Background(), request(&v1.AcquireRequest{TurnId: j.Turn, Generation: j.Generation, Epoch: j.Epoch, WorkerId: owner.store.workerID, ClaimId: j.ClaimID, WorkerStartedAtMs: proto.Int64(time.Now().UnixMilli())}, cfg.ServiceToken))
	if err != nil {
		t.Fatal(err)
	}
	in := response.Msg
	j.Operation, j.User, j.Topic, j.Agent, j.Revision, j.SharedID = in.OperationId, in.UserId, in.TopicId, in.AgentId, in.HistoryRev, owner.storeID()
	j.Attempt, j.AttemptDigest = "paid", "request\ndigest"
	tr := &turn{Service: owner, j: j, input: in}
	if err = tr.restore(); err != nil {
		t.Fatal(err)
	}
	if err = tr.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	expireOwner(t, tr)
	fresh, _ := start(t, cfg)
	waitPhase(t, fresh, "done")
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.attempts.Load() != 0 || host.commit == nil || host.commit.Epoch != j.Epoch+1 || host.commit.GetResult().FinishReason != "interrupted" {
		t.Fatal("uncertain paid call replayed")
	}
}
