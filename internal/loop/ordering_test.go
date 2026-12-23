package loop

import (
	"errors"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func TestManifestOrder(t *testing.T) {
	old := &v1.ToolDefinition{Name: "write", Namespace: "local", ApiName: "write", Version: 1, Target: "device", Executor: "adapter", SerializeBy: "path"}
	next := &v1.ToolDefinition{Name: "edit", Namespace: "local", ApiName: "edit", Version: 1, Target: "device", Executor: "adapter", SerializeBy: "file_path"}
	defs := map[string]*v1.ToolDefinition{"write": old, "edit": next}
	action := func(d *v1.ToolDefinition, idx uint32, args string) *v1.Action {
		return &v1.Action{Executor: d.Executor, Status: "approved", Proposal: &v1.Proposal{ActionId: d.Name, AttemptId: "run", IterationNo: 1, OriginTurn: "turn", DefinitionVersion: 1, Target: d.Target, DeadlineMs: 23, Call: &v1.ToolCall{Id: d.Name, Name: d.Name, Index: idx, ArgumentsJson: args}}}
	}
	first := action(old, 0, `{"path":" /tmp/one "}`)
	later := action(next, 1, `{"file_path":"/tmp/one"}`)
	check := func(expected *v1.Action, wantErr error) {
		t.Helper()
		batch, err := Batch([]*v1.Action{later, first}, defs, 1, 2)
		if !errors.Is(err, wantErr) || expected == nil && len(batch) != 0 || expected != nil && (len(batch) != 1 || batch[0] != expected) {
			t.Fatalf("batch=%v error=%v, wanted %v %v", batch, err, expected, wantErr)
		}
	}
	check(first, nil)
	first.Status = "pending"
	check(nil, nil)
	first.Status = "unknown"
	check(nil, ErrDependency)
	first.Status = "rejected"
	check(later, nil)
	first.Status = "pending"
	later.Proposal.Call.ArgumentsJson = `{"file_path":" /tmp/other"}`
	check(later, nil)
	later.Proposal.Call.ArgumentsJson = `{}`
	check(nil, nil)
	later.Proposal.AttemptId = "other"
	check(later, nil)
	later.Proposal.AttemptId = "run"
	later.Proposal.IterationNo = 2
	check(later, nil)
	later.Proposal.IterationNo = 1
	check(nil, nil)
	next.Namespace = "cloud"
	check(later, nil)
	old.Ordered, next.Ordered = true, true
	check(nil, nil)
	first.Status = "approved"
	old.ReadOnly, next.ReadOnly = true, true
	check(first, nil)
	first.Status = "failed"
	check(later, nil)
}

func TestNoProgressOnDeniedBudget(t *testing.T) {
	d := &v1.RecoveryDelta{}
	a := &v1.Action{Status: "limited", Proposal: &v1.Proposal{ActionId: "a", Call: &v1.ToolCall{Name: "search"}}}
	for i, key := range []string{"x", "y", "z"} {
		if got := RecordProgress(d, []string{key}, []*v1.Action{proto.CloneOf(a)}, nil) != ""; got != (i == 2) {
			t.Fatalf("step %d stalled=%v", i, got)
		}
	}
	if RecordProgress(d, []string{"q"}, []*v1.Action{a}, []*v1.ModelMessage{{Role: "user"}}) != "" {
		t.Fatal("ignored new user input")
	}
}
