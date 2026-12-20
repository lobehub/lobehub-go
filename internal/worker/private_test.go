package worker

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

func TestChangedPolicyDropsPriorPrivateContinuation(t *testing.T) {
	for _, change := range []string{"tools", "instructions", "authorization", "policy", "capabilities"} {
		t.Run(change, func(t *testing.T) {
			h, _, wake := newPlanHost(t, "signed")
			h.plan.Route.Capabilities = append(h.plan.Route.Capabilities, "reasoning", "signatures")
			h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
				switch n {
				case 1:
					return &v1.StreamModelResponse{Complete: true, ReasoningDelta: "private", ReasoningSignature: "opaque", TextDelta: "answer", FinishReason: "tool_calls", ToolCalls: []*v1.ToolCall{{Name: "lookup", Id: "call", ArgumentsJson: "{}", Signature: "call-signature"}}}
				case 2:
					h.mu.Lock()
					defer h.mu.Unlock()
					switch change {
					case "tools":
						h.plan.Versions.Tools++
					case "instructions":
						h.plan.Versions.Instructions++
					case "authorization":
						h.plan.Versions.Authorization++
					case "policy":
						h.plan.Versions.Policy++
					case "capabilities":
						h.plan.Versions.Capabilities++
					}
					return rejection(q, "plan_changed", "not_sent")
				}
				return nil
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.input) != 3 || h.invoked != 1 {
				t.Fatalf("input=%d executed=%d", len(h.input), h.invoked)
			}
			prior := h.input[1].Messages
			if len(prior) < 2 || prior[len(prior)-2].Signature != "opaque" {
				t.Fatal("lost the valid in-turn signature before refresh")
			}
			q := h.input[2]
			if !proto.Equal(q.Plan.Versions, h.plan.Versions) || q.BaseDigest != "" {
				t.Fatal("old plan survived refresh")
			}
			if len(q.Messages) != 3 || len(q.Messages[1].ToolCalls) != 1 || q.Messages[2].ToolCallId != "call" || q.Messages[1].Content != "answer" {
				t.Fatal("lost visible history or tool pair")
			}
			m := q.Messages[1]
			if m.Signature != "" || m.Reasoning != "" || m.ToolCalls[0].Signature != "" {
				t.Fatal("old signed state survived a change in the authorized prefix")
			}
		})
	}
}

func TestCheckpointDoesNotRevivePrivateStateOnNewOwner(t *testing.T) {
	tr := localJournal(t)
	tr.input.Plan.Route.Capabilities = []string{"text", "reasoning", "signatures"}
	addLocalRun(tr, 20)
	response := tr.state.Runs[0].Response
	response.Provider, response.RouteRef, response.Signature, response.Reasoning = "p", "p/m", "opaque", "private"
	recovery, err := tr.recovery()
	if err != nil {
		t.Fatal(err)
	}
	tr.input.Recovery = recovery
	tr.state = nil
	tr.j.Epoch++
	if err := tr.restore(); err != nil {
		t.Fatal(err)
	}
	out, err := tr.compile(&loop.Policy{}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	last := out.Messages[len(out.Messages)-1]
	if last.Signature != "" || last.Reasoning != "" || last.Content != response.Content || tr.state.Runs[0].Response.Signature != "opaque" {
		t.Fatal("new lease reused private state or rewrote its durable record")
	}
}
