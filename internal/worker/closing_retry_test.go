package worker

import (
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func unavailableFrame(q *v1.StreamModelRequest) *v1.StreamModelResponse {
	return &v1.StreamModelResponse{Complete: true, FinishReason: "error", ErrorMessage: "unavailable", Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "unknown", ErrorClass: "provider_error", MappingJson: `{"retry":true}`}}
}

// The host counts a repeated closing request as the same extra iteration.
func TestClosingAnswerRetriesInPlace(t *testing.T) {
	h, _, send := newGroupHost(t, onlyTool)
	h.plan.Budget.MaxRuns = 1
	calls := h.provider
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		switch n {
		case 1:
			return calls(n, q)
		case 2:
			return unavailableFrame(q)
		}
		return nil
	}
	send(1)
	result := h.result(t)
	if len(h.input) != 3 || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(len(h.input), result.ErrorMessage, result.FinishReason, result.OutputText)
	}
	for _, q := range h.input[1:] {
		if last := q.Messages[len(q.Messages)-1]; q.IterationNo != 2 || len(q.Plan.Tools) != 0 || last.Role != "system" || last.Content != wrapUp {
			t.Fatal("wrong closing request", q.IterationNo, len(q.Plan.Tools), last)
		}
	}
	if h.input[1].PlanDigest == h.input[2].PlanDigest || h.input[1].RequestKey == h.input[2].RequestKey {
		t.Fatal("attempts share an identity")
	}
}

func TestTimeLimitDuringBackoffEndsWithAnAnswer(t *testing.T) {
	h, _, send := newGroupHost(t, func(int) []*v1.ToolCall { return nil })
	end := time.Now().Add(1600 * time.Millisecond)
	h.plan.Budget.DeadlineMs = end.UnixMilli()
	h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if len(q.Plan.Tools) > 0 {
			return unavailableFrame(q)
		}
		return nil
	}
	send(1)
	result := h.result(t)
	last := h.input[len(h.input)-1]
	if last.IterationNo != 1 || last.Messages[len(last.Messages)-1].Content != wrapUp || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(len(h.input), last.IterationNo, result.ErrorMessage, result.FinishReason, result.OutputText)
	}
	if late := time.Since(end); late < 0 || late > time.Second {
		t.Fatal("waited past the limit", late)
	}
}
