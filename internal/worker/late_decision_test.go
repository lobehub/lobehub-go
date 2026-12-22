package worker

import (
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func priorRejection(turn string) *v1.Command {
	p := &v1.Proposal{ActionId: "prior-a", DispatchId: "prior-d", OwnerTurn: turn, OriginTurn: "prior",
		Call: &v1.ToolCall{Name: "lookup", Id: "old-call", ArgumentsJson: "{}"}, ArgsDigest: sum([]byte("{}")),
		Target: "test", DefinitionVersion: 7, IterationNo: 1, AttemptId: "old-attempt", DeadlineMs: time.Now().Add(time.Hour).UnixMilli()}
	return &v1.Command{CommandId: "reject-prior", Kind: "decision", Text: "choose a different source", Action: &v1.Action{Proposal: p, Version: 2, Status: "rejected", Executor: "adapter"}}
}

func TestPriorRejectionAccompaniesNaturalFollowUp(t *testing.T) {
	h, _, send := newPlanHost(t, "rejection-and-steer")
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if n == 1 {
			reject := priorRejection(q.TurnId)
			reject.Seq = 2
			steer := &v1.Command{CommandId: "steer", Kind: "followUps", Seq: 3}
			h.mu.Lock()
			h.commands = append(h.commands, reject, steer)
			h.mu.Unlock()
			send(3)
		}
		return nil
	}
	send(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	result := h.submitted[0].GetResult()
	if h.invoked != 0 || len(result.Runs) != 2 || len(result.Runs[1].Inputs) != 2 || len(result.Runs[1].Adopted) != 1 {
		t.Fatal("rejection did not follow normal model progression", h.invoked, len(result.Runs))
	}
	m := result.Runs[1].Inputs[0]
	if m.Role != "user" || m.Content != "Tool update for lookup (old-call): choose a different source" || m.ToolCallId != "" || result.Runs[1].Inputs[1].Content != "change" {
		t.Fatal("rejection lost its content or displaced the follow-up")
	}
}

func TestPriorDecisionWhileWaitingForCurrentApproval(t *testing.T) {
	h, s, send := newPlanHost(t, "approval")
	send(1)
	await(t, h.parked)
	waitPhase(t, s, parked)
	prior := priorRejection("op1")
	prior.Seq = 2
	h.mu.Lock()
	h.commands = append(h.commands, prior)
	h.mu.Unlock()
	// Even a caller asking to wake cannot force a refusal from another
	// turn to break this turn's unrelated approval wait.
	if _, err := s.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: "op1", Generation: 1, Command: prior, Wake: true})); err != nil {
		t.Fatal(err)
	}
	keys := s.store.keys("op1")
	if score, err := s.store.db.ZScore(t.Context(), keys[1], "op1").Result(); err != nil || int64(score) <= time.Now().Add(10*time.Second).UnixMilli() {
		t.Fatal("old refusal woke the waiting owner", err)
	}
	h.mu.Lock()
	h.action.Status = "rejected"
	h.action.Version++
	h.commands = append(h.commands, &v1.Command{Seq: 3, CommandId: "local-refusal", Kind: "decision", Action: proto.CloneOf(h.action), Text: "user declined"})
	h.mu.Unlock()
	send(3)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	result := h.submitted[0].GetResult()
	if h.invoked != 0 || h.acquisitions != 2 || len(h.input) != 2 || len(result.Runs) != 2 || len(result.Runs[1].Inputs) != 2 {
		t.Fatal("lost normal approval boundary", h.invoked, h.acquisitions, len(h.input), len(result.Runs))
	}
	inputs := result.Runs[1].Inputs
	if inputs[0].Role != "tool" || inputs[0].Content != "user declined" || inputs[1].Role != "user" || inputs[1].Content != "Tool update for lookup (old-call): choose a different source" {
		t.Fatal("lost rejection text or invalid result ordering", inputs)
	}
}

func TestBlockedContentHasNoReceipt(t *testing.T) {
	blocked := &v1.Action{Status: "rejected", DecisionContent: "not permitted by the active policy"}
	text, parts := actionOutput(blocked)
	if text != blocked.DecisionContent || len(parts) > 0 || blocked.Receipt != nil {
		t.Fatal("host disposition was replaced")
	}
}
