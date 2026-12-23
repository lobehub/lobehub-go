package worker

import (
	"strings"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestPendingApprovalParksOnlySubAgents(t *testing.T) {
	for _, test := range []struct {
		executor, parent string
		parks            bool
	}{
		{executor: "device"},
		{executor: "browser"},
		{executor: "device", parent: "parent-turn", parks: true},
		{executor: "browser", parent: "parent-turn", parks: true},
		{executor: "child", parks: true},
		{executor: "adapter", parent: "parent-turn", parks: true},
	} {
		t.Run(test.executor+"/"+test.parent, func(t *testing.T) {
			tr := localJournal(t)
			tr.input.Plan.Budget.ParentTurn = test.parent
			call := &v1.ToolCall{Id: "call", Name: "tool", ArgumentsJson: "{}"}
			run := &v1.RunRecord{IterationNo: 1, AttemptId: "attempt", ActionIds: []string{"action"}, Response: &v1.ModelMessage{Id: "attempt", Role: "assistant", ToolCalls: []*v1.ToolCall{call}}}
			tr.state.Runs = append(tr.state.Runs, run)
			tr.action(&v1.Action{Proposal: &v1.Proposal{ActionId: "action", Call: call, AttemptId: "attempt", OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn, DeadlineMs: time.Now().Add(time.Hour).UnixMilli()}, Status: "pending", Executor: test.executor, WaitInTurn: true, Version: 1})
			if err := tr.collect(run); err != nil {
				t.Fatal(err)
			}
			if parked := tr.j.Phase == parking; parked != test.parks {
				t.Fatal("wrong wait", tr.j.Phase, tr.state.NextIntent)
			}
			if !test.parks && (tr.state.NextIntent != "model" || len(tr.state.Pending) != 1 || !strings.Contains(tr.state.Pending[0].Content, "pending_approval")) {
				t.Fatal("the model was not told that approval is pending", tr.state.Pending)
			}
		})
	}
}
