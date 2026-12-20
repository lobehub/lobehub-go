package plan

import (
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestIndependentAndSharedWindows(t *testing.T) {
	for _, tc := range []struct {
		r     *v1.Route
		value uint64
		known bool
	}{
		{&v1.Route{}, 0, false},
		{&v1.Route{ContextWindow: 1000, ReservedOutput: 200, SafetyMargin: 50}, 750, true},
		{&v1.Route{ContextWindow: 1000, ReservedOutput: 200, SafetyMargin: 50, InputLimit: proto.Uint64(600)}, 550, true},
		{&v1.Route{IndependentWindows: true, ReservedOutput: 200, InputLimit: proto.Uint64(1000), SafetyMargin: 50}, 950, true},
		{&v1.Route{IndependentWindows: true, ContextWindow: 500, ReservedOutput: 200}, 0, false},
		{&v1.Route{InputLimit: proto.Uint64(0), ContextWindow: 50}, 0, true},
		{&v1.Route{ContextWindow: 1, ReservedOutput: 500}, 0, true},
	} {
		n, k := Budget(tc.r)
		if n != tc.value || k != tc.known {
			t.Fatal(tc.r, n, k)
		}
	}
}

func TestUsageEvidenceDoesNotDoubleCount(t *testing.T) {
	e := &v1.ContextEstimate{Input: 10, Budget: 15}
	usage := &v1.TokenUsage{InputTokens: proto.Uint64(7), CacheRead: proto.Uint64(6), OutputTokens: proto.Uint64(0)}
	panel := Panel(e, "attempt", 1, usage, "sent")
	if panel["input"] != uint64(7) || panel["adjustment"] != int64(-3) || panel["remaining"] != int64(8) {
		t.Fatal(panel)
	}
	evidence := panel["usage"].(map[string]any)
	if evidence["outputTokens"] != uint64(0) || evidence["cacheWrite"] != nil {
		t.Fatal(evidence)
	}
	panel = Panel(e, "b", 1, &v1.TokenUsage{TotalTokens: proto.Uint64(9)}, "sent")
	if panel["estimated"] != true || panel["adjustment"] != nil || panel["input"] != uint64(10) {
		t.Fatal(panel)
	}
}

func TestUsageInputWithoutProviderEvidenceIsNotMeasured(t *testing.T) {
	e := &v1.ContextEstimate{Input: 10, Budget: 15}
	for _, usage := range []*v1.TokenUsage{
		{InputTokens: proto.Uint64(3), Source: "unknown"},
		{InputTokens: proto.Uint64(3), Source: "derived"},
		{InputTokens: proto.Uint64(1 << 53), Source: "provider"},
	} {
		panel := Panel(e, "attempt", 1, usage, "sent")
		if panel["estimated"] != true || panel["adjustment"] != nil || panel["input"] != uint64(10) {
			t.Error("unexpected measured input", panel)
		}
	}
}
