package worker

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func TestCompactionVersionsReachTrace(t *testing.T) {
	h, _, wake := newPlanHost(t, "coverage")
	h.plan.Route.ContextWindow = 2250
	h.history = []*v1.ModelMessage{{Id: "covered", Role: "user", Content: strings.Repeat("history ", 4000)}}
	wake(1)
	await(t, h.done)
	h.awaitDiagnostics(t)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.input) != 1 || len(h.traces) != 1 || len(h.input[0].Messages) != 2 {
		t.Fatal("unexpected dispatch or trace count")
	}
	summary := h.input[0].Messages[0]
	var step struct {
		Loop struct {
			Transformations []compiler.Change
			Summarized      []string
		}
	}
	if err := json.Unmarshal(h.traces[0].Payload, &step); err != nil {
		t.Fatal(err)
	}
	if summary.Version == "" || !slices.Equal(step.Loop.Summarized, []string{"covered"}) || !slices.ContainsFunc(step.Loop.Transformations, func(c compiler.Change) bool {
		return c.Kind == "summarized" && c.Source == summary.Id && c.Version == summary.Version
	}) {
		t.Fatal("archive lost coverage of submitted summary")
	}
}
