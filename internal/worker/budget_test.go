package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func TestBudgetFeedbackWithReportedLimit(t *testing.T) {
	for _, scenario := range []string{"known", "unknown", "no-room", "before-dispatch"} {
		t.Run(scenario, func(t *testing.T) {
			h, _, wake := newPlanHost(t, scenario)
			if scenario == "before-dispatch" {
				h.plan.Route.ContextWindow = 1025
				// No dispatched steps need a trace seal on this synthetic host.
				h.plan.TracePolicy = "off"
			} else if scenario != "no-room" {
				for i := 0; i < 40; i++ {
					h.history = append(h.history, &v1.ModelMessage{Id: fmt.Sprintf("history-%d", i), Role: "user", Content: strings.Repeat("fact ", 95)})
				}
			}
			h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				frame := rejection(q, "context_length_exceeded", "rejected")
				if scenario == "known" {
					frame.Evidence.MappingJson = `{"overflow":{"scope":"context","input":9000,"limit":8192}}`
				}
				return frame
			}
			wake(1)
			await(t, h.done)
			if scenario != "before-dispatch" {
				h.awaitDiagnostics(t)
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			if result.FinishReason != "context_budget" || h.invoked != 0 || result.Usage != nil {
				t.Fatalf("outcome=%s, invocations=%d", result.FinishReason, h.invoked)
			}
			var panel struct {
				AttemptID   string `json:"attemptId"`
				Disposition string
				Blocked     struct {
					Source, LargestKind            string
					Input, Limit, Largest, Repairs uint64
				}
			}
			if err := json.Unmarshal([]byte(result.ContextJson), &panel); err != nil {
				t.Fatal(err)
			}
			blocked := panel.Blocked
			switch scenario {
			case "known", "unknown":
				if len(h.traces) != 3 || !bytes.Contains(h.traces[2].Payload, []byte(`"blocked"`)) || bytes.Contains(h.traces[1].Payload, []byte(`"blocked"`)) {
					t.Fatal("only the final rejection should report a terminal budget error")
				}
				if len(h.input) != 3 || panel.Disposition != "rejected" || blocked.Source != "provider" || blocked.Repairs != 2 {
					t.Fatalf("calls=%d blocked=%+v", len(h.input), panel)
				}
				if scenario == "known" && (blocked.Input != 9000 || blocked.Limit != 7168) {
					t.Fatal("failed to reserve output", blocked)
				}
				if scenario == "unknown" && (blocked.Input != 0 || blocked.Limit != 0) {
					t.Fatal("fabricated provider limits", blocked)
				}
				previous := ^uint64(0)
				for _, q := range h.input {
					now := compiler.Estimate(q.Plan, q.SystemRole, q.Messages).Input
					if now >= previous {
						t.Fatalf("repair did not shrink %d after %d", now, previous)
					}
					previous = now
				}
			case "no-room":
				if len(h.input) != 1 || panel.AttemptID != h.input[0].AttemptId || panel.Disposition != "rejected" || blocked.Source != "estimated" || blocked.Input <= blocked.Limit || blocked.Largest == 0 || blocked.LargestKind == "" {
					t.Fatal("lost latest confirmed input or budget explanation", panel)
				}
			case "before-dispatch":
				if len(h.input) != 0 || panel.AttemptID != "" || panel.Disposition != "not_sent" || blocked.Input <= blocked.Limit || blocked.Source != "estimated" {
					t.Fatal("fabricated model attempt", panel)
				}
			}
		})
	}
}

func TestNamedInputLimitIsBoundToRejection(t *testing.T) {
	route := &v1.Route{ReservedOutput: 20}
	e := &v1.RequestEvidence{Disposition: "rejected", ErrorClass: "context_length_exceeded", MappingJson: `{"overflow":{"scope":"input","input":110,"limit":100}}`}
	if n, ok := reportedLimit(e, route).InputBound(route); !ok || n != 100 {
		t.Fatal("deducted output twice")
	}
	e.Disposition = "unknown"
	if reportedLimit(e, route) != nil {
		t.Fatal("accepted a transport ambiguity")
	}
	e.Disposition = "rejected"
	for _, mapping := range []string{"{}", `{"overflow":{"scope":"input","limit":100,"input":99}}`, `{"overflow":{"scope":"unknown","input":101,"limit":100}}`} {
		e.MappingJson = mapping
		if reportedLimit(e, route) != nil {
			t.Fatal("accepted incomplete token evidence")
		}
	}
}
