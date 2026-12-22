package worker

import (
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
	"google.golang.org/protobuf/proto"
)

func TestSamplingDowngradeThroughPhysicalAttempts(t *testing.T) {
	const options = `{"temperature":0,"top_p":0.75,"max_tokens":64,"deploymentName":"chosen"}`
	for _, tc := range []struct {
		name   string
		want   int
		reason string
	}{
		{"temperature", 2, "stop"}, {"notPresent", 1, "error"}, {"uncertain", 1, "error"}, {"metered", 1, "error"},
		{"partial", 1, "error"}, {"secondOption", 2, "error"}, {"required", 1, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, wake := newPlanHost(t, tc.name)
			h.plan.Route.OptionsJson = options
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i > 1 {
					if tc.name == "secondOption" {
						return rejection(q, "unsupported_top_p", "rejected")
					}
					return nil
				}
				frame := rejection(q, "unsupported_temperature", "rejected")
				switch tc.name {
				case "notPresent":
					frame.Evidence.ErrorClass = "unsupported_frequency_penalty"
				case "uncertain":
					frame.Evidence.Disposition = "unknown"
				case "metered":
					frame.Usage = &v1.TokenUsage{InputTokens: proto.Uint64(1)}
				case "partial":
					frame.TextDelta = "started"
				case "required":
					frame.Evidence.ErrorClass = "unsupported_parameter"
				}
				return frame
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.input) != tc.want || len(h.traces) != tc.want || h.submitted[0].GetResult().FinishReason != tc.reason {
				t.Fatalf("unexpected attempts=%d reason=%s", len(h.input), h.submitted[0].GetResult().FinishReason)
			}
			if h.plan.Route.OptionsJson != options || h.input[0].Plan.Route.OptionsJson != options {
				t.Fatal("mutated frozen route")
			}
			if tc.want == 2 {
				a, b := h.input[0], h.input[1]
				var retained map[string]any
				if err := json.Unmarshal([]byte(b.Plan.Route.OptionsJson), &retained); err != nil || len(retained) != 3 || retained["top_p"] != 0.75 || retained["max_tokens"] != float64(64) || retained["deploymentName"] != "chosen" {
					t.Fatal("changed additional options")
				}
				if len(b.Plan.Tools) != 1 || !proto.Equal(a.Plan.Tools[0], b.Plan.Tools[0]) || !proto.Equal(a.Plan.Versions, b.Plan.Versions) || a.AttemptId == b.AttemptId || a.IterationNo != b.IterationNo {
					t.Fatal("lost tools, authorization, or attempt identity")
				}
				if !strings.Contains(string(h.traces[1].Payload), `"source":"temperature"`) {
					t.Fatal("missing downgrade evidence")
				}
			}
		})
	}
}

func TestOnlyWhitelistedSamplersCanBeOmitted(t *testing.T) {
	const opts = `{"temperature":0,"top_p":0.8,"presence_penalty":0,"frequency_penalty":0,"max_tokens":9007199254740993}`
	for _, key := range []string{"temperature", "top_p", "presence_penalty", "frequency_penalty", "max_tokens", "arbitrary"} {
		var p loop.Policy
		decision := p.After(&v1.RunRecord{ErrorClass: "provider_error"}, &v1.RequestEvidence{Disposition: "rejected", ErrorClass: "unsupported_" + key})
		next, ok := compiler.WithoutSampler(opts, key)
		expected := key != "max_tokens" && key != "arbitrary"
		if decision.Retry != expected || ok != expected {
			t.Fatal(key)
		}
		if ok && (strings.Contains(next, key) || !strings.Contains(next, "9007199254740993") || decision.OmitSampler != key) {
			t.Fatal("lost frozen options")
		}
	}
}
