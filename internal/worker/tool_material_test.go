package worker

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Exercise both admission projections against the same immutable host plan.
func TestBuiltinToolMaterialAtDispatch(t *testing.T) {
	for _, mode := range []string{"active", "text-only", "removed"} {
		t.Run(mode, func(t *testing.T) {
			h, s, wake := newPlanHost(t, "plain")
			h.plan.Materials = []*v1.Material{
				{Kind: "system", Origin: "agent", Id: "base", Text: "base"},
				{Kind: "instruction", Origin: "builtin-tools", Id: "instruction", Text: "tool-only instructions", Required: true},
				{Kind: "catalog", Origin: "builtin-tools", Id: "tools", Text: "tool-only catalog"},
			}
			if mode == "text-only" {
				h.plan.Route.Capabilities = []string{"text"}
			}
			if mode == "removed" {
				h.plan.Tools = nil
			}
			original := proto.CloneOf(h.plan)
			preview := func(p *v1.Plan) uint64 {
				t.Helper()
				response, err := s.Preview(t.Context(), request(&v1.PreviewRequest{OperationId: "op1", Plan: p, Messages: []*v1.ModelMessage{{Role: "user", Content: "task"}}}, s.cfg.ServiceToken))
				if err != nil {
					t.Fatal(err)
				}
				return response.Msg.Input
			}
			base := proto.CloneOf(h.plan)
			base.Materials = base.Materials[:1]
			got, want := preview(h.plan), preview(base)
			if (mode == "active" && got <= want) || (mode != "active" && got != want) {
				t.Error("preview does not match the effective tools")
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			if !proto.Equal(h.plan, original) || len(h.input) != 1 {
				t.Fatal("host plan changed or unexpected model call count")
			}
			sent := h.input[0]
			if mode == "active" {
				if !strings.Contains(sent.SystemRole, "tool-only instructions") || len(sent.Plan.Tools) != 1 {
					t.Fatal("missing instructions for an enabled tool")
				}
			} else if sent.SystemRole != "base" || len(sent.Plan.Tools) != 0 || strings.Contains(sent.String(), "tool-only") {
				t.Fatal("stale instructions survived a route or grant change")
			}
		})
	}
}

// Switch and steer during the stream, so the next two requests must consume
// fresh plans over Sync. The middle route still has the agent's source
// material but cannot currently send its declarations.
func TestBuiltinToolMaterialAcrossLiveSwitches(t *testing.T) {
	for _, mode := range []string{"text-only", "revoked"} {
		t.Run(mode, func(t *testing.T) {
			h, _, wake := newPlanHost(t, "tool-material-switch")
			h.plan.Features = append(h.plan.Features, "switch.v1")
			h.plan.Materials = []*v1.Material{
				{Kind: "system", Origin: "agent", Id: "base", Text: "base"},
				{Kind: "instruction", Origin: "builtin-tools", Id: "rule", Text: "tool-only instructions", Required: true},
				{Kind: "catalog", Origin: "builtin-tools", Id: "tools", Text: "tool-only catalog"},
			}
			original := proto.CloneOf(h.plan)
			h.adopt = func(q *v1.AdoptFollowUpsRequest) (*v1.AdoptFollowUpsResponse, error) {
				return &v1.AdoptFollowUpsResponse{Messages: []*v1.ModelMessage{{Id: fmt.Sprint("u", q.SeenSeq), Role: "user", Content: "continue"}}}, nil
			}
			h.provider = func(i int, _ *v1.StreamModelRequest) *v1.StreamModelResponse {
				if i > 2 {
					return nil
				}
				h.mu.Lock()
				p := h.plan
				p.Versions.Route++
				p.Versions.Tools++
				p.Versions.Authorization++
				if i == 1 {
					p.Route.Provider, p.Route.Model, p.Route.RouteRef = "other", "text", "b"
					if mode == "text-only" {
						p.Route.Capabilities = []string{"text"}
					} else {
						p.Tools = nil
					}
				} else {
					p.Route, p.Tools = original.Route, original.Tools
				}
				seq := uint64(len(h.commands) + 2)
				h.commands = append(h.commands,
					&v1.Command{Seq: seq, CommandId: fmt.Sprint("route-", seq), Kind: "switch", Provider: p.Route.Provider, Model: p.Route.Model},
					&v1.Command{Seq: seq + 1, CommandId: fmt.Sprint("steer-", seq), Kind: "followUps"},
				)
				h.mu.Unlock()
				wake(seq + 1)
				return nil
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.input) != 3 || h.invoked != 0 || h.submitted[0].SeenSeq != 5 {
				t.Fatal("unexpected dispatch or inbox sequence", len(h.input), h.invoked, h.submitted[0].SeenSeq)
			}
			for i, q := range h.input {
				if q.BaseDigest != "" {
					t.Fatal("a provider prefix crossed a route boundary")
				}
				if i == 1 {
					if q.Plan.Route.RouteRef != "b" || len(q.Plan.Tools) != 0 || q.SystemRole != "base" || strings.Contains(q.String(), "tool-only") {
						t.Fatal("disabled tools escaped into the intermediate request")
					}
					continue
				}
				catalogs := 0
				for _, message := range q.Messages {
					for _, part := range message.Parts {
						if part.Origin == "builtin-tools" && part.Kind == "catalog" && part.Text == "tool-only catalog" {
							catalogs++
						}
					}
				}
				if !proto.Equal(q.Plan.Route, original.Route) || len(q.Plan.Tools) != 1 || strings.Count(q.SystemRole, "tool-only instructions") != 1 || catalogs != 1 {
					t.Fatal("the active model did not receive its own tool instructions and catalog", i)
				}
			}
		})
	}
}
