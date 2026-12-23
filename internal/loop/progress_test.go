package loop

import (
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Fixed arguments are normal for polling a job, so the same call and the same
// result are allowed as often as in the legacy runtime.
func TestRepeatedCallLimit(t *testing.T) {
	d := new(v1.RecoveryDelta)
	pending := []*v1.Action{{Status: "completed", Receipt: &v1.Receipt{Status: "completed", ResultDigest: []byte("running")}}}
	for n := 1; n <= 20; n++ {
		if got := RecordProgress(d, []string{"status"}, pending, nil) == "tool_call_repeat_limit"; got != (n == 20) {
			t.Fatalf("round %d: stopped %v", n, got)
		}
	}
}

func TestLimitedCallsStopEarlier(t *testing.T) {
	d := new(v1.RecoveryDelta)
	for n := 1; n <= 3; n++ {
		if got := RecordProgress(d, []string{string(rune('a' + n))}, []*v1.Action{{Status: "limited"}}, nil) == "tool_call_repeat_limit"; got != (n == 3) {
			t.Fatalf("round %d: stopped %v", n, got)
		}
	}
}

// A user who writes meanwhile does not make an invented name exist. Only a call
// that resolves ends the streak, as in the legacy runtime.
func TestUnresolvedCallsStopDespiteUserMessages(t *testing.T) {
	d := new(v1.RecoveryDelta)
	unknown := []*v1.Action{{Status: "rejected", Proposal: &v1.Proposal{}}}
	resolved := []*v1.Action{{Status: "completed", Proposal: &v1.Proposal{DefinitionVersion: 1}, Receipt: &v1.Receipt{Status: "completed"}}}
	steer := []*v1.ModelMessage{{Role: "user", Content: "go on"}}
	round := func(calls []*v1.Action, inputs []*v1.ModelMessage) string {
		return RecordProgress(d, []string{"key"}, calls, inputs)
	}
	for n, calls := range [][]*v1.Action{unknown, unknown, resolved, unknown, unknown} {
		if got := round(calls, steer); got != "" {
			t.Fatalf("round %d: stopped with %s", n+1, got)
		}
	}
	if got := round(unknown, steer); got != "tool_name_unresolved" {
		t.Fatalf("kept calling tools that do not exist: %q", got)
	}
}

// A setting can replace an ordered tool while its call waits for a decision.
func TestReplacedToolReleasesItsPlace(t *testing.T) {
	defs := map[string]*v1.ToolDefinition{"write": {Name: "write", Version: 2, Executor: "adapter", Ordered: true}}
	action := func(id string, index uint32, version uint64, status string) *v1.Action {
		return &v1.Action{Executor: "adapter", Status: status, Proposal: &v1.Proposal{ActionId: id, AttemptId: "run", DefinitionVersion: version, DeadlineMs: 10, Call: &v1.ToolCall{Id: id, Name: "write", Index: index}}}
	}
	next := action("next", 1, 2, "approved")
	for status, want := range map[string]int{"pending": 1, "claimed": 0} {
		got, err := Batch([]*v1.Action{action("old", 0, 1, status), next}, defs, 1, 4)
		if err != nil || len(got) != want {
			t.Errorf("%s: %v %v", status, got, err)
		}
	}
	if _, err := Batch([]*v1.Action{action("old", 0, 1, "unknown"), next}, defs, 1, 4); err != ErrDependency {
		t.Error("passed a write whose effect is unknown", err)
	}
	// The approved call itself is returned so that the model can be told.
	if got, err := Batch([]*v1.Action{action("old", 0, 1, "approved")}, defs, 1, 4); err != nil || len(got) != 1 {
		t.Error(got, err)
	}
}
