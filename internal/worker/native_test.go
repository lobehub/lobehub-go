package worker

import (
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestOnlyConfirmedToolFramesCanRegister(t *testing.T) {
	for _, mode := range []string{"absent", "unbound", "unknown", "not_sent", "rejected", "hosted", "valid", "untraced"} {
		t.Run(mode, func(t *testing.T) {
			h, _, wake := newPlanHost(t, mode)
			if mode == "untraced" {
				h.plan.TracePolicy = "off"
			}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i > 1 {
					return nil
				}
				proof := &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent", Protocol: "messages"}
				switch mode {
				case "absent":
					proof = nil
				case "unbound":
					proof.Digest = ""
				case "hosted":
					proof.ErrorClass = "provider_action_unverified"
				case "valid", "untraced":
				default:
					proof.Disposition = mode
				}
				return &v1.StreamModelResponse{Complete: true, FinishReason: "tool_calls", Evidence: proof, ToolCalls: []*v1.ToolCall{fakeCall("call")}}
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			if mode == "valid" || mode == "untraced" {
				if h.grants != 1 || h.invoked != 1 || len(h.input) != 2 || result.FinishReason != "stop" {
					t.Fatalf("confirmed function did not complete: grants=%d calls=%d attempts=%d reason=%s", h.grants, h.invoked, len(h.input), result.FinishReason)
				}
			} else if h.action != nil || h.invoked != 0 || h.grants != 0 || len(h.input) != 1 || result.FinishReason != "error" || len(result.Runs) != 1 || len(result.Runs[0].Response.GetToolCalls()) > 0 {
				t.Fatalf("unconfirmed tool reached registration or retry: grants=%d calls=%d attempts=%d reason=%s", h.grants, h.invoked, len(h.input), result.FinishReason)
			}
		})
	}
}
