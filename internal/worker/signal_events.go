package worker

import (
	"fmt"
	"slices"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

const signalTraceFeature = "agent_signal.v1"

// Runtime step sources are telemetry only. Record them with the actual step
// clocks and ordinal, before hashing or retrying its immutable trace batch.
// Only the authorized host can dispatch completion policies and their effects.
func (t *turn) captureStepSources(step *v1.TraceStep, fields map[string]any) {
	plan := t.input.GetPlan()
	j := t.j
	if plan.GetTracePolicy() != "full" || !slices.Contains(plan.Features, signalTraceFeature) ||
		j.Scope == "visitor" || slices.Contains(plan.Features, "visitor.v1") || j.Topic == "" || j.Operation == "" {
		return
	}
	source := func(phase string, at int64) any {
		id := fmt.Sprintf("%s:%s:%d", j.Operation, phase, step.Seq-1)
		return map[string]any{
			"type": "agent_signal.source", "timestamp": at,
			"data": map[string]string{
				"scopeKey": "topic:" + j.Topic, "sourceType": "runtime." + phase + "_step",
				"sourceId": id, "chainId": "chain:" + id, "rootSourceId": id,
			},
		}
	}
	events, _ := fields["events"].([]any)
	ordered := make([]any, 0, len(events)+2)
	ordered = append(ordered, source("before", step.StartMs))
	ordered = append(ordered, events...)
	fields["events"] = append(ordered, source("after", step.EndMs))
}
