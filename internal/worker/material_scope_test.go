package worker

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestBoundInstructionRoute(t *testing.T) {
	for _, mode := range []string{"match", "route", "provider", "unbound", "required"} {
		t.Run(mode, func(t *testing.T) {
			h, worker, wake := newPlanHost(t, "plain")
			route := h.plan.Route
			m := &v1.Material{Kind: "instruction", Id: "scoped", Origin: "model", Provider: route.Provider, RouteRef: route.RouteRef, Text: "bound rules"}
			switch mode {
			case "route", "required":
				m.RouteRef = "other"
			case "provider":
				m.Provider = "other"
			case "unbound":
				m.RouteRef = ""
			}
			m.Required = mode == "required"
			h.plan.Materials = []*v1.Material{m}
			original := proto.CloneOf(h.plan)
			res, err := worker.Preview(t.Context(), request(&v1.PreviewRequest{OperationId: "op1", Plan: h.plan, Messages: []*v1.ModelMessage{{Role: "user", Content: "task"}}}, worker.cfg.ServiceToken))
			if err != nil {
				t.Fatal(err)
			}
			if slices.Contains(res.Msg.Unknown, "required_material") != m.Required {
				t.Error("preview did not report an unavailable required source")
			}
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			if !proto.Equal(h.plan, original) {
				t.Fatal("mutated host material")
			}
			if m.Required {
				if len(h.input) != 0 || h.submitted[0].GetResult().FinishReason != "required_material" {
					t.Fatal("dispatched without required authority", len(h.input))
				}
				return
			}
			if len(h.input) != 1 {
				t.Fatal("missing request", len(h.input))
			}
			q := h.input[0]
			if mode == "match" {
				if q.SystemRole != m.Text {
					t.Fatal("missing authorized instruction")
				}
			} else if q.SystemRole != "" || len(q.Plan.Materials) != 0 || strings.Contains(q.String(), m.Text) {
				t.Fatal("a route-private instruction crossed channels")
			}
		})
	}
}
