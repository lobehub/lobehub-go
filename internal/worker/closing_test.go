package worker

import (
	"context"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The wording is the one the model reads in the legacy runtime.
const wrapUp = "You have reached the step or time limit for this run. Write your final response now: summarize what you completed, list what remains unfinished, and recommend the next steps. Do not attempt to use any tools."

// The host judges whether a finished reply answers anything. A reply of only
// thinking or search results does, as in the legacy runtime.
func TestAnswerWithoutTextIsTheHostsDecision(t *testing.T) {
	for name, confirmed := range map[string]bool{"accepted": true, "unconfirmed": false} {
		t.Run(name, func(t *testing.T) {
			h, _, send := newGroupHost(t, func(int) []*v1.ToolCall { return nil })
			h.provider = func(_ int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				frame := &v1.StreamModelResponse{Complete: true, FinishReason: "stop", ReasoningDelta: "thought"}
				if confirmed {
					frame.Evidence = &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}
				}
				return frame
			}
			send(1)
			result := h.result(t)
			if (result.ErrorMessage == "") != confirmed || (result.FinishReason == "stop") != confirmed || result.Reasoning != "thought" {
				t.Fatal(result.ErrorMessage, result.FinishReason, result.Reasoning)
			}
		})
	}
}

func TestTimeLimitWithoutAnAnswerIsNotAFailure(t *testing.T) {
	h, _, send := newGroupHost(t, onlyTool)
	end := time.Now().Add(1500 * time.Millisecond)
	h.plan.Budget.DeadlineMs = end.UnixMilli()
	h.tool = func(context.Context, string) { time.Sleep(time.Until(end) + 100*time.Millisecond) }
	calls := h.provider
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		frame := calls(n, q)
		if n > 1 {
			frame.TextDelta = ""
		}
		return frame
	}
	send(1)
	result := h.result(t)
	h.requireClosing(t, 2)
	if result.ErrorMessage != "" || result.FinishReason != "deadline" || result.OutputText != "" {
		t.Fatal(result.ErrorMessage, result.FinishReason, result.OutputText)
	}
}

func onlyTool(int) []*v1.ToolCall { return []*v1.ToolCall{toolCall("lookup", newID(), `{}`)} }

func (h *groupHost) requireClosing(t *testing.T, iteration uint32) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, q := range h.input {
		last := q.Messages[len(q.Messages)-1]
		closing := i == len(h.input)-1
		if (len(q.Plan.Tools) == 0) != closing || (last.Role == "system" && last.Content == wrapUp) != closing {
			t.Fatal("wrong request", i+1, "of", len(h.input), "tools", len(q.Plan.Tools), last.Role, last.Content)
		}
	}
	if q := h.input[len(h.input)-1]; q.IterationNo != iteration {
		t.Fatal("iteration", q.IterationNo)
	}
}

func TestStepLimitEndsWithAnAnswer(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 2 {
			return nil
		}
		return onlyTool(round)
	})
	h.plan.Budget.MaxRuns = 2
	send(1)
	result := h.result(t)
	h.requireClosing(t, 3)
	if h.invoked != 2 || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(h.invoked, result.ErrorMessage, result.FinishReason, result.OutputText)
	}
}

// Tools of the current step finish first. They are results the answer reports.
func TestTimeLimitEndsWithAnAnswer(t *testing.T) {
	h, _, send := newGroupHost(t, func(round int) []*v1.ToolCall {
		if round > 1 {
			return nil
		}
		return onlyTool(round)
	})
	end := time.Now().Add(1500 * time.Millisecond)
	h.plan.Budget.DeadlineMs = end.UnixMilli()
	h.tool = func(context.Context, string) { time.Sleep(time.Until(end) + 100*time.Millisecond) }
	send(1)
	result := h.result(t)
	h.requireClosing(t, 2)
	if h.invoked != 1 || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(h.invoked, result.ErrorMessage, result.FinishReason, result.OutputText)
	}
}

func TestTimeLimitDoesNotCutAnAnswer(t *testing.T) {
	h, _, send := newGroupHost(t, func(int) []*v1.ToolCall { return nil })
	end := time.Now().Add(1200 * time.Millisecond)
	h.plan.Budget.DeadlineMs = end.UnixMilli()
	h.provider = func(int, *v1.StreamModelRequest) *v1.StreamModelResponse {
		time.Sleep(time.Until(end) + 100*time.Millisecond)
		return nil
	}
	send(1)
	result := h.result(t)
	if len(h.input) != 1 || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(len(h.input), result.ErrorMessage, result.FinishReason, result.OutputText)
	}
}

func TestClosingAnswerRunsNoTools(t *testing.T) {
	for name, text := range map[string]string{"text": "partial summary", "calls only": ""} {
		t.Run(name, func(t *testing.T) {
			h, _, send := newGroupHost(t, onlyTool)
			h.plan.Budget.MaxRuns = 1
			calls := h.provider
			h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				frame := calls(n, q)
				if n > 1 {
					frame.TextDelta = text
				}
				return frame
			}
			send(1)
			result := h.result(t)
			h.requireClosing(t, 2)
			last := result.Runs[len(result.Runs)-1].Response
			reason, left := "stop", 0
			if text == "" {
				// The host writes its own notice in place of an empty answer.
				reason, left = "max_steps", 1
			}
			if h.invoked != 1 || result.ErrorMessage != "" || result.FinishReason != reason || result.OutputText != text || len(last.ToolCalls) != left {
				t.Fatal(h.invoked, result.ErrorMessage, result.FinishReason, result.OutputText, len(last.ToolCalls))
			}
		})
	}
}

// As in the legacy runtime, a message sent before the closing request joins it.
func TestClosingAnswerReadsAnEarlierMessage(t *testing.T) {
	h, _, send := newGroupHost(t, onlyTool)
	h.plan.Budget.MaxRuns = 1
	calls := h.provider
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if n == 1 {
			return calls(n, q)
		}
		return nil
	}
	h.tool = func(context.Context, string) {
		h.mu.Lock()
		h.commands = []*v1.Command{{Seq: 2, CommandId: "message", Kind: "followUps"}}
		h.mu.Unlock()
		send(2)
	}
	send(1)
	result := h.result(t)
	h.requireClosing(t, 2)
	asked := h.input[1].Messages
	if joined := asked[len(asked)-2]; joined.Id != "u2" || joined.Role != "user" {
		t.Fatal("message before the closing prompt", joined.Role, joined.Content)
	}
	if len(h.adoptions) != 1 || h.adoptions[0].IterationNo != 2 || result.ErrorMessage != "" || result.FinishReason != "stop" {
		t.Fatal(len(h.adoptions), result.ErrorMessage, result.FinishReason)
	}
}

// A message sent during the last answer starts the next turn instead.
func TestClosingAnswerIsTheLastRequest(t *testing.T) {
	h, _, send := newGroupHost(t, onlyTool)
	h.plan.Budget.MaxRuns = 1
	calls := h.provider
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if n == 1 {
			return calls(n, q)
		}
		h.mu.Lock()
		h.commands = []*v1.Command{{Seq: 2, CommandId: "message", Kind: "followUps"}}
		h.mu.Unlock()
		send(2)
		return nil
	}
	send(1)
	result := h.result(t)
	h.requireClosing(t, 2)
	if len(h.adoptions) != 0 || result.ErrorMessage != "" || result.FinishReason != "stop" {
		t.Fatal(len(h.adoptions), result.ErrorMessage, result.FinishReason)
	}
}

// Nobody answered the approval in time. The turn reports what is still open.
func TestTimeLimitEndsAWaitWithAnAnswer(t *testing.T) {
	h, _, send := newPlanHost(t, "approval")
	h.plan.Budget.DeadlineMs = time.Now().Add(1500 * time.Millisecond).UnixMilli()
	send(1)
	await(t, h.parked)
	await(t, h.done)
	(&groupHost{planHost: h}).requireClosing(t, 2)
	result := h.submitted[0].GetResult()
	if result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" || h.grants != 0 {
		t.Fatal(result.ErrorMessage, result.FinishReason, result.OutputText, h.grants)
	}
}
