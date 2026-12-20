package plan

import (
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func actionExample() ([]*v1.ModelMessage, *v1.Action) {
	h := pair("attempt", "call")
	h[1].Id = "action/2"
	a := &v1.Action{Proposal: &v1.Proposal{ActionId: "action", AttemptId: h[0].Id, Call: h[0].ToolCalls[0]}, Version: 2, Status: "failed"}
	return h, a
}

func TestExtractUsesOnlyBoundStructuredStatus(t *testing.T) {
	for _, tc := range []string{"trusted", "unlinked", "future", "untrusted"} {
		t.Run(tc, func(t *testing.T) {
			h, a := actionExample()
			h[1].Content = `{"status":"completed","text":"` + strings.Repeat("value", 3000) + `"}`
			p := baseline()
			p.Route.ContextWindow = 2500
			switch tc {
			case "unlinked":
				a.Proposal.AttemptId = "other"
			case "future":
				h[1].Id = "action/3"
			case "untrusted":
				a.Status = "future"
			}
			in := Input{Plan: p, Actions: []*v1.Action{a}, History: append(h, prompt("latest", "task"))}
			got := compile(t, in)
			if len(got.Messages) != 3 || got.Messages[1].Version == "" || got.Messages[1].ToolCallId != "call" {
				t.Fatal("lost the source or its pair")
			}
			var partial struct {
				Source    string
				Truncated bool
				Action    *struct{ Status string }
			}
			if err := json.Unmarshal([]byte(got.Messages[1].Content), &partial); err != nil || partial.Source != h[1].Id || !partial.Truncated {
				t.Fatalf("unreadable result extract: %v", err)
			}
			if tc == "trusted" {
				if partial.Action == nil || partial.Action.Status != "failed" {
					t.Fatal("lost verified failure")
				}
			} else if partial.Action != nil {
				t.Fatal("an unverified status was attached")
			}
		})
	}
}

func TestHandoffUsesCurrentReceiptsAndRetainsOutstandingPairs(t *testing.T) {
	h, a := actionExample()
	h[0].Content = strings.Repeat("history ", 1800)
	h[1].Id = "action/1"
	h[1].Content = `{"status":"pending_approval","executed":false}`
	p := baseline()
	p.Route.ContextWindow = 1800
	in := Input{Plan: p, Actions: []*v1.Action{a}, History: append(h, prompt("latest", "latest constraints"))}
	out := compile(t, in)
	if len(out.Covered) != 2 || len(out.Messages) != 2 || !strings.Contains(out.Messages[0].Content, `"failed":1`) ||
		!strings.Contains(out.Messages[0].Content, `"status":"failed"`) || out.Messages[1].Content != "latest constraints" {
		t.Fatal("missing latest action status or retained task")
	}
	// The historical placeholder is immutable. Only the structured record can
	// supersede its pending status. Unknown projections must not imply execution.
	if !strings.Contains(h[1].Content, "pending_approval") {
		t.Fatal("source changed")
	}
	if strings.Contains(out.Messages[0].Content, "pending_approval") {
		t.Fatal("a superseded approval appeared in a current extract")
	}
	a.Status = "pending"
	a.Version = 1
	for _, portable := range []bool{false, true} {
		in.Portable = portable
		if _, err := new(Compiler).Compile(in); err == nil {
			t.Fatal("dropped unapproved action")
		}
	}
}
