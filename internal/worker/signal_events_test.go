package worker

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestSignalSourcesSurroundRealStepEvents(t *testing.T) {
	j := &job{Turn: "op_a", Operation: "op_a", Topic: "tpc_a", Epoch: 1}
	owner := &turn{Service: &Service{}, j: j, input: &v1.AcquireResponse{Plan: &v1.Plan{TracePolicy: "full", Features: []string{"trace.v1", "agent_signal.v1"}}}}
	model := &v1.TraceStep{Type: "call_llm", StartMs: 10, EndMs: 51, IterationNo: 1}
	event := map[string]any{"type": "stream_end", "finishReason": "tool_calls"}
	owner.capture(model, map[string]any{"events": []any{event}}, map[string]any{})
	tool := &v1.TraceStep{Type: "call_tool", StartMs: 56, EndMs: 65, IterationNo: 1, ActionId: "tool_a"}
	owner.capture(tool, map[string]any{}, map[string]any{})
	source := func(name, id string, at float64) any {
		return map[string]any{"type": "agent_signal.source", "timestamp": at, "data": map[string]any{
			"scopeKey": "topic:tpc_a", "sourceType": "runtime." + name + "_step", "sourceId": id, "chainId": "chain:" + id, "rootSourceId": id,
		}}
	}
	for _, tc := range []struct {
		step *v1.TraceStep
		want []any
	}{
		{model, []any{source("before", "op_a:before:0", 10), event, source("after", "op_a:after:0", 51)}},
		{tool, []any{source("before", "op_a:before:1", 56), source("after", "op_a:after:1", 65)}},
	} {
		var step struct{ Events []any }
		if err := json.Unmarshal(tc.step.Payload, &step); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(step.Events, tc.want) {
			t.Fatalf("step %d events = %#v, want %#v", tc.step.Seq, step.Events, tc.want)
		}
		if !slices.Equal(tc.step.Digest, sum(tc.step.Payload)) {
			t.Fatal("signal chain was not committed with the step")
		}
	}
	if !slices.Contains(features(), "agent_signal.v1") {
		t.Fatal("not negotiated")
	}
}

func TestSignalSourcesRequireOptInAndNonVisitor(t *testing.T) {
	for _, tc := range []struct {
		scope, policy string
		flags         []string
	}{
		{"", "full", []string{"trace.v1"}},
		{"visitor", "full", []string{"agent_signal.v1"}},
		{"", "full", []string{"agent_signal.v1", "visitor.v1"}},
		{"", "off", []string{"agent_signal.v1"}},
	} {
		owner := &turn{Service: &Service{}, j: &job{Scope: tc.scope, Operation: "op_a", Topic: "topic"}, input: &v1.AcquireResponse{Plan: &v1.Plan{TracePolicy: tc.policy, Features: tc.flags}}}
		step := &v1.TraceStep{Type: "call_tool", IterationNo: 1}
		owner.capture(step, map[string]any{}, map[string]any{})
		var decoded struct{ Events []any }
		if err := json.Unmarshal(step.Payload, &decoded); err != nil || len(decoded.Events) != 0 {
			t.Fatalf("unexpected events for %v: %s", tc, step.Payload)
		}
	}
}
