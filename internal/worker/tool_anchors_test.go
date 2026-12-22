package worker

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func TestToolDeltaFallsBackOnceToAuthorizedDefinitions(t *testing.T) {
	for _, mode := range []string{"rejected", "repeat", "partial", "usage", "unknown", "unbound", "disabled", "proposal", "untraced"} {
		t.Run(mode, func(t *testing.T) {
			h, _, wake := newPlanHost(t, mode)
			if mode == "disabled" {
				h.plan.Features = slices.DeleteFunc(h.plan.Features, func(feature string) bool { return feature == compiler.ToolAnchorFeature })
			} else if !slices.Contains(h.plan.Features, compiler.ToolAnchorFeature) {
				h.plan.Features = append(h.plan.Features, compiler.ToolAnchorFeature)
			}
			if mode == "untraced" {
				h.plan.TracePolicy = "off"
			}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i > 1 && mode != "repeat" {
					return nil
				}
				frame := rejection(q, "unsupported_tool_delta", "rejected")
				switch mode {
				case "unknown":
					frame.Evidence.Disposition = "unknown"
				case "unbound":
					frame.Evidence.Digest = ""
				case "partial":
					frame.TextDelta = "partial"
				case "usage":
					frame.Usage = &v1.TokenUsage{InputTokens: proto.Uint64(4)}
				case "proposal":
					frame.ToolCalls = []*v1.ToolCall{fakeCall("call")}
				}
				return frame
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			expected, reason := 1, "error"
			if mode == "rejected" || mode == "untraced" {
				expected, reason = 2, "stop"
			}
			if mode == "repeat" {
				expected = 2
			}
			if len(h.input) != expected || h.invoked != 0 || h.submitted[0].GetResult().FinishReason != reason {
				t.Fatalf("requests=%d grants=%d reason=%s", len(h.input), h.grants, h.submitted[0].GetResult().FinishReason)
			}
			if expected == 2 {
				initial, retry := h.input[0], h.input[1]
				unchanged := proto.CloneOf(initial.Plan)
				unchanged.Features = slices.DeleteFunc(unchanged.Features, func(feature string) bool { return feature == compiler.ToolAnchorFeature })
				if retry.IterationNo != initial.IterationNo || retry.AttemptId == initial.AttemptId || !proto.Equal(retry.Plan, unchanged) ||
					!slices.Contains(initial.Plan.Features, compiler.ToolAnchorFeature) || len(retry.Plan.Tools) != 1 {
					t.Error("retry mutated authority or failed to fold declarations into the baseline")
				}
			}
		})
	}
}
