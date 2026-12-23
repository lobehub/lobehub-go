package worker

import (
	"fmt"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
	"google.golang.org/protobuf/proto"
	"slices"
	"strings"
	"testing"
	"time"
)

func rejection(q *v1.StreamModelRequest, kind, state string) *v1.StreamModelResponse {
	return &v1.StreamModelResponse{ErrorMessage: "rejected", Complete: true, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: state, ErrorClass: kind}}
}
func TestPhysicalAttempts(t *testing.T) {
	for _, tc := range []struct {
		scenario string
		requests int
		reason   string
	}{
		{"overflow", 3, "stop"}, {"portable", 2, "stop"}, {"limit", 2, "stop"}, {"change", 2, "stop"},
		{"stale", 1, "plan_changed"}, {"unknown", 1, "error"}, {"unavailable", 2, "stop"}, {"dropped", 2, "stop"}, {"refused", 1, "error"}, {"partial", 1, "error"}, {"metered", 1, "error"}, {"truncated", 1, "error"}, {"unshrinkable", 1, "context_budget"}, {"rejectRepeat", 2, "error"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			t.Parallel()
			h, _, wake := newPlanHost(t, tc.scenario)
			if tc.scenario == "overflow" {
				for n := 0; n < 40; n++ {
					h.history = append(h.history, &v1.ModelMessage{Role: "user", Id: fmt.Sprintf("h%d", n), Content: strings.Repeat("fact ", 95)})
				}
			}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i > 1 && tc.scenario != "rejectRepeat" && !(tc.scenario == "overflow" && i == 2) {
					return nil
				}
				switch tc.scenario {
				case "overflow", "unshrinkable":
					return rejection(q, "context_length_exceeded", "rejected")
				case "portable", "rejectRepeat":
					return rejection(q, "unsupported_feature", "rejected")
				case "unknown":
					return rejection(q, "unsupported_feature", "unknown")
				case "unavailable", "dropped", "refused":
					res := rejection(q, "provider_error", "unknown")
					res.Evidence.MappingJson = map[string]string{"unavailable": `{"status":503}`, "dropped": `{}`, "refused": `{"retry":false}`}[tc.scenario]
					if tc.scenario == "dropped" {
						res.TextDelta = "half an ans"
						res.Usage = &v1.TokenUsage{TotalTokens: proto.Uint64(12)}
					}
					return res
				case "limit":
					return rejection(q, "rate_limited", "rejected")
				case "change", "stale":
					if tc.scenario == "change" {
						h.mu.Lock()
						h.plan.Route.Model = "different"
						h.plan.Versions.Route++
						h.mu.Unlock()
					}
					return rejection(q, "plan_changed", "not_sent")
				case "partial":
					res := rejection(q, "rate_limited", "rejected")
					res.TextDelta = "partial"
					return res
				case "metered":
					res := rejection(q, "rate_limited", "rejected")
					res.Usage = &v1.TokenUsage{InputTokens: proto.Uint64(8)}
					return res
				case "truncated":
					return &v1.StreamModelResponse{FinishReason: "length", ToolCalls: []*v1.ToolCall{{Id: "call", Name: "lookup", ArgumentsJson: "{}"}}, Complete: true}
				}
				return nil
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			output := h.submitted[0].GetResult()
			if len(h.input) != tc.requests || h.invoked != 0 || output.FinishReason != tc.reason || len(h.traces) != tc.requests || len(output.Runs) > 1 {
				t.Fatalf("calls=%d invocations=%d traces=%d reason=%s iterations=%d", len(h.input), h.invoked, len(h.traces), output.FinishReason, len(output.Runs))
			}
			if tc.scenario == "unknown" && output.ContextJson != "" {
				t.Fatal("uncertain dispatch replaced confirmed context")
			}
			if tc.scenario == "dropped" && (output.OutputText != "answer" || output.Runs[0].AttemptId != h.input[1].AttemptId) {
				t.Fatal("the new attempt did not replace the interrupted draft", output.OutputText)
			}
			ids := map[string]bool{}
			for i, q := range h.input {
				if q.IterationNo != 1 {
					t.Fatal("retry started a new iteration")
				}
				assertTraceIteration(t, h.traces[i], q.IterationNo, q.AttemptId)
				for _, id := range []string{q.AttemptId, q.PlanDigest, q.RequestKey} {
					if id == "" || ids[id] {
						t.Fatal("reused dispatch", id)
					}
					ids[id] = true
				}
				if i == 0 {
					continue
				}
				switch tc.scenario {
				case "portable":
					if len(q.Plan.Tools) != 0 || len(h.input[0].Plan.Tools) == 0 {
						t.Fatal("feature downgrade lost")
					}
				case "change":
					if q.Model != "different" {
						t.Fatal("no recompile")
					}
				case "overflow":
					prev := h.input[i-1]
					if compiler.Estimate(q.Plan, q.SystemRole, q.Messages).Input >= compiler.Estimate(prev.Plan, prev.SystemRole, prev.Messages).Input || q.Messages[len(q.Messages)-1].Id != "u" {
						t.Fatal("shrink failed")
					}
				}
			}
		})
	}
}
func TestStopDuringRateLimit(t *testing.T) {
	h, _, wake := newPlanHost(t, "stopBackoff")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		return rejection(q, "rate_limited", "rejected")
	}
	wake(1)
	await(t, h.first)
	h.mu.Lock()
	h.commands = append(h.commands, &v1.Command{Kind: "stop", CommandId: "stop", Seq: 2})
	h.mu.Unlock()
	start := time.Now()
	wake(2)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.input) != 1 || h.submitted[0].GetResult().FinishReason != "stopped" || time.Since(start) > 900*time.Millisecond {
		t.Fatal("did not interrupt backoff", len(h.input), time.Since(start))
	}
}

// A user can switch routes after a known rejection but before the retry's
// Sync. The old route's fallback cannot be applied to the new grant.
func TestRetryDowngradeDoesNotFollowSwitch(t *testing.T) {
	for _, reason := range []string{"unsupported_feature", "unsupported_tool_delta"} {
		t.Run(reason, func(t *testing.T) {
			h, _, wake := newPlanHost(t, "retry-and-switch")
			h.plan.Features = append(h.plan.Features, compiler.ToolAnchorFeature, "switch.v1")
			h.plan.Materials = []*v1.Material{{Kind: "instruction", Id: "rule", Origin: "builtin-tools", Text: "old guidance"}}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i == 1 {
					h.mu.Lock()
					p := h.plan
					p.Versions.Route++
					p.Versions.Authorization++
					p.Versions.Tools++
					p.Versions.Instructions++
					p.Route.Provider, p.Route.Model, p.Route.RouteRef = "other", "new-model", "second"
					p.Tools = []*v1.ToolDefinition{matrixTool("read", 9)}
					p.Materials[0].Text = "new guidance"
					h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "switch", Kind: "switch", Provider: p.Route.Provider, Model: p.Route.Model})
					h.mu.Unlock()
					wake(2)
				}
				return rejection(q, reason, "rejected")
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.input) != 2 || h.invoked != 0 || h.submitted[0].GetResult().FinishReason != "error" {
				t.Fatal("switch reset the per-iteration retry ceiling", len(h.input))
			}
			q := h.input[1]
			if q.Plan.Route.RouteRef != "second" || len(q.Plan.Tools) != 1 || q.Plan.Tools[0].Name != "read" ||
				!slices.Contains(q.Plan.Features, compiler.ToolAnchorFeature) || q.SystemRole != "new guidance" ||
				q.BaseDigest != "" || strings.Contains(q.String(), "old guidance") {
				t.Fatal("obsolete downgrade or instructions carried over to an independently authorized route")
			}
		})
	}
}
