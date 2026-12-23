package loop

import (
	"encoding/json"
	"errors"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
	"slices"
	"testing"
)

func TestRegisteredProgressUsesFrozenBinding(t *testing.T) {
	first := &v1.Action{Executor: "device", Proposal: &v1.Proposal{
		Call:   &v1.ToolCall{Id: "first", Name: "read", ArgumentsJson: `{"x":1,"y":2}`},
		Target: "laptop", DefinitionVersion: 2, DeviceOwnerId: "owner",
	}}
	other := proto.CloneOf(first)
	other.Proposal.Call.Id = "other"
	other.Proposal.Call.ArgumentsJson = `{"y":2, "x":1}`
	key := func(action *v1.Action) string {
		t.Helper()
		keys, err := ProgressKeys([]*v1.Action{action})
		if err != nil {
			t.Fatal(err)
		}
		return keys[0]
	}
	if key(first) != key(other) {
		t.Fatal("call ID changed progress")
	}
	other.Proposal.DefinitionVersion++
	if key(first) == key(other) {
		t.Fatal("replaced tool considered identical")
	}
	other.Proposal.DefinitionVersion--
	other.Proposal.DeviceOwnerId = "new-owner"
	if key(first) == key(other) {
		t.Fatal("different enrollment considered identical")
	}
	if _, err := ProgressKeys([]*v1.Action{nil}); err == nil {
		t.Fatal("empty action")
	}
}

func TestValidateWholeGroup(t *testing.T) {
	a := &v1.ToolCall{Id: "a", Name: "read", ArgumentsJson: `{"x":1,"y":[{},false]}`}
	b := &v1.ToolCall{Id: "b", Name: "read", ArgumentsJson: `{ "y":[{}, false], "x":1 }`, DependsOn: []string{"a"}}
	if err := Validate([]*v1.ToolCall{a, b}); err != nil {
		t.Fatal(err)
	}
	for _, calls := range [][]*v1.ToolCall{{b, a}, {a, a}, {nil, b}, {{Name: "read"}}, nil} {
		if err := Validate(calls); !errors.Is(err, ErrCalls) {
			t.Errorf("accepted invalid group %v", calls)
		}
	}
	// The host answers these two. They must not take the other calls down.
	if err := Validate([]*v1.ToolCall{a, {Id: "x", Name: "unknown", ArgumentsJson: "{}"}, {Id: "y", Name: "read", ArgumentsJson: `{"x":`}}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`{"x":`, `{} []`, `null`, `[]`} {
		if _, err := Arguments(&v1.ToolCall{ArgumentsJson: bad}); !errors.Is(err, ErrCalls) {
			t.Errorf("accepted unreadable arguments %q", bad)
		}
	}
	// The approval card and the executor read the last value of a repeated key.
	if args, err := Arguments(&v1.ToolCall{ArgumentsJson: `{"x":{},"x":1}`}); err != nil || args["x"] != json.Number("1") {
		t.Error("repeated key", args, err)
	}
	if args, err := Arguments(&v1.ToolCall{ArgumentsJson: " "}); err != nil || len(args) != 0 {
		t.Error("absent arguments", args, err)
	}
	same := []*v1.Action{{Proposal: &v1.Proposal{Call: a}}, {Proposal: &v1.Proposal{Call: b}}}
	if keys, err := ProgressKeys(same); err != nil || keys[0] != keys[1] {
		t.Error("order of keys changed progress", keys, err)
	}
}
func TestResourceAndDependencyOrder(t *testing.T) {
	defs := map[string]*v1.ToolDefinition{"read": {Name: "read", Target: "store", ReadOnly: true}, "write": {Name: "write", Target: "store"}, "dev": {Name: "dev", Executor: "device", Target: "d", ReadOnly: true}}
	makeAction := func(name, id, status string, deps ...string) *v1.Action {
		def := defs[name]
		return &v1.Action{Executor: def.Executor, Status: status, Proposal: &v1.Proposal{AttemptId: "step", DeadlineMs: 10, Target: def.Target, ActionId: id, Call: &v1.ToolCall{Id: id, Name: name, DependsOn: deps}}}
	}
	read := makeAction("read", "a", "approved")
	wait := makeAction("write", "b", "pending")
	dep := makeAction("read", "d", "approved", "b")
	read2 := makeAction("read", "c", "approved")
	da := makeAction("dev", "e", "approved")
	db := makeAction("dev", "f", "approved")
	write := makeAction("write", "g", "approved")
	list := []*v1.Action{read, wait, read2, dep, da, db, write}
	check := func(max uint32, want ...*v1.Action) {
		t.Helper()
		got, err := Batch(list, defs, 1, max)
		if err != nil || !slices.Equal(got, want) {
			t.Fatal(got, err)
		}
	}
	check(0, read)
	check(2, read, read2)
	check(8, read, read2, da)
	read.Status = "completed"
	read2.Status = "completed"
	da.Status = "completed"
	wait.Status = "approved"
	check(8, wait)
	wait.Status = "claimed"
	check(8)
	wait.Status = "completed"
	wait.Receipt = &v1.Receipt{Status: "completed"}
	check(8, dep, db)
	dep.Status = "completed"
	db.Status = "completed"
	check(2, write)
	dep.Status = "approved"
	wait.Status = "unknown"
	if _, err := Batch(list, defs, 1, 8); !errors.Is(err, ErrDependency) {
		t.Fatal(err)
	}
}
func TestNoProgressResetByUserOrNewFacts(t *testing.T) {
	keys := []string{"same args"}
	d := new(v1.RecoveryDelta)
	result := []*v1.Action{{Status: "pending"}}
	for i := 0; i < 20; i++ {
		if (RecordProgress(d, keys, result, nil) != "") != (i == 19) {
			t.Fatal("wrong guard", i)
		}
	}
	if RecordProgress(d, keys, result, []*v1.ModelMessage{{Role: "user", Content: "try again"}}) != "" || d.Stalled != 0 {
		t.Fatal("user did not reset guard")
	}
	result[0].Status = "completed"
	if RecordProgress(d, keys, result, nil) != "" || d.Stalled != 0 {
		t.Fatal("changed result not counted")
	}
}
