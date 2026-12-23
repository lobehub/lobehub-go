package worker

import (
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The provider's refusal ends the turn. The user decides whether to compact
// and try again, so nothing is resent on their behalf.
func TestOverflowEndsTheTurnWithTheReportedLimit(t *testing.T) {
	for _, scenario := range []string{"known", "unknown"} {
		t.Run(scenario, func(t *testing.T) {
			h, _, wake := newPlanHost(t, scenario)
			// Far beyond the local estimate of the window, which decides nothing.
			h.history = []*v1.ModelMessage{{Id: "old", Role: "user", Content: strings.Repeat("fact ", 20_000)}}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				frame := rejection(q, "context_length_exceeded", "rejected")
				if scenario == "known" {
					frame.Evidence.MappingJson = `{"overflow":{"scope":"context","input":9000,"limit":8192}}`
				}
				return frame
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			if result.FinishReason != "context_budget" || len(h.input) != 1 || len(h.input[0].Messages) != 2 || result.Usage != nil {
				t.Fatalf("outcome=%s requests=%d", result.FinishReason, len(h.input))
			}
			var panel struct {
				AttemptID   string `json:"attemptId"`
				Disposition string
				Blocked     struct {
					Source       string
					Input, Limit uint64
				}
			}
			if err := json.Unmarshal([]byte(result.ContextJson), &panel); err != nil {
				t.Fatal(err)
			}
			blocked := panel.Blocked
			if panel.AttemptID != h.input[0].AttemptId || panel.Disposition != "rejected" || blocked.Source != "provider" {
				t.Fatal("lost the explanation of the refusal", panel)
			}
			if scenario == "known" && (blocked.Input != 9000 || blocked.Limit != 7168) {
				t.Fatal("failed to reserve output", blocked)
			}
			if scenario == "unknown" && (blocked.Input != 0 || blocked.Limit != 0) {
				t.Fatal("fabricated provider limits", blocked)
			}
		})
	}
}

func TestReportedLimitNeedsCompleteEvidence(t *testing.T) {
	route := &v1.Route{ReservedOutput: 20}
	panel := func(mapping string) map[string]any {
		return overflowPanel(&v1.RequestEvidence{MappingJson: mapping}, route)
	}
	if p := panel(`{"overflow":{"scope":"input","input":110,"limit":100}}`); p["limit"] != uint64(100) {
		t.Fatal("deducted output twice", p)
	}
	for _, mapping := range []string{"", "{}", `{"overflow":{"scope":"input","limit":100,"input":99}}`, `{"overflow":{"scope":"unknown","input":101,"limit":100}}`} {
		if p := panel(mapping); p["limit"] != nil || p["input"] != nil {
			t.Fatal("accepted incomplete token evidence", p)
		}
	}
}
