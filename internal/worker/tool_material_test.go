package worker

import (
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
