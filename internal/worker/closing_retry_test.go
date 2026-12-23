package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"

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

// refusingHost ends some model requests before they reach a provider.
type refusingHost struct {
	*groupHost
	refuse func(n int, q *v1.StreamModelRequest) bool
}

func (h *refusingHost) StreamModel(ctx context.Context, r *connect.Request[v1.StreamModelRequest], s *connect.ServerStream[v1.StreamModelResponse]) error {
	h.mu.Lock()
	n := len(h.input) + 1
	refused := h.refuse(n, r.Msg)
	if refused {
		h.input = append(h.input, r.Msg)
	}
	h.mu.Unlock()
	if refused {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("refused"))
	}
	return h.groupHost.StreamModel(ctx, r, s)
}

func newRefusingHost(t *testing.T, refuse func(int, *v1.StreamModelRequest) bool) (*groupHost, func(uint64)) {
	t.Helper()
	g := &groupHost{byID: map[string]*v1.Action{}, expires: time.Now().Add(time.Minute)}
	_, _, send := newPlanHost(t, "group", func(h *planHost) testEndpoints {
		g.planHost = h
		return &refusingHost{groupHost: g, refuse: refuse}
	})
	return g, send
}

// A host of an earlier release admits nothing past the limits, so the limit
// itself is the outcome and not a failure.
func TestRefusedClosingRequestKeepsTheLimit(t *testing.T) {
	h, send := newRefusingHost(t, func(_ int, q *v1.StreamModelRequest) bool { return len(q.Plan.Tools) == 0 })
	h.plan.Budget.MaxRuns = 1
	h.provider = func(_ int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		return &v1.StreamModelResponse{Complete: true, FinishReason: "tool_calls", ToolCalls: onlyTool(1), Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
	}
	send(1)
	result := h.result(t)
	if len(h.input) != 2 || result.ErrorMessage != "" || result.FinishReason != "max_steps" {
		t.Fatal(len(h.input), result.ErrorMessage, result.FinishReason)
	}
}

// The time limit can pass between compiling a request and its admission.
func TestRequestRefusedAtTheTimeLimitEndsWithAnAnswer(t *testing.T) {
	end := time.Now().Add(1200 * time.Millisecond)
	h, send := newRefusingHost(t, func(_ int, q *v1.StreamModelRequest) bool {
		if len(q.Plan.Tools) == 0 {
			return false
		}
		time.Sleep(time.Until(end) + 20*time.Millisecond)
		return true
	})
	h.plan.Budget.DeadlineMs = end.UnixMilli()
	send(1)
	result := h.result(t)
	if len(h.input) != 2 || result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != "answer" {
		t.Fatal(len(h.input), result.ErrorMessage, result.FinishReason, result.OutputText)
	}
}
