package worker

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestPendingApprovalParksSubAgentsAndVisitors(t *testing.T) {
	for _, test := range []struct {
		executor, parent, scope string
		parks                   bool
	}{
		{executor: "device"},
		{executor: "browser"},
		{executor: "device", parent: "parent-turn", parks: true},
		{executor: "browser", parent: "parent-turn", parks: true},
		{executor: "child", parks: true},
		{executor: "adapter", parent: "parent-turn", parks: true},
		{executor: "device", scope: "visitor", parks: true},
		{executor: "browser", scope: "visitor", parks: true},
		{executor: "mcp", scope: "visitor", parks: true},
	} {
		t.Run(test.executor+"/"+test.parent+test.scope, func(t *testing.T) {
			tr := localJournal(t)
			tr.j.Scope = test.scope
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

// The previous engine writes corrected arguments into the call itself, so the
// next request shows the model what was executed.
func TestCorrectedArgumentsReachTheModel(t *testing.T) {
	tr := localJournal(t)
	tr.j.Scope = "visitor"
	first := &v1.ToolCall{Id: "call-1", Name: "tool", ArgumentsJson: `{"to":"a"}`}
	second := &v1.ToolCall{Id: "call-2", Name: "tool", ArgumentsJson: `{"to":"b"}`, Index: 1}
	run := &v1.RunRecord{IterationNo: 1, AttemptId: "attempt", ActionIds: []string{"one", "two"}, Response: &v1.ModelMessage{Id: "attempt", Role: "assistant", ToolCalls: []*v1.ToolCall{first, second}}}
	tr.state.Runs = append(tr.state.Runs, run)
	pending := func(id string, call *v1.ToolCall) *v1.Action {
		return &v1.Action{Proposal: &v1.Proposal{ActionId: id, Call: call, ArgsDigest: sum([]byte(call.ArgumentsJson)), AttemptId: "attempt", OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn}, Status: "pending", Executor: "mcp", WaitInTurn: true, Version: 1}
	}
	one, two := pending("one", first), pending("two", second)
	tr.action(one)
	tr.action(two)
	shown := func() string {
		history := tr.history()
		calls := history[len(history)-1].ToolCalls
		return calls[0].ArgumentsJson + calls[1].ArgumentsJson
	}
	if got := shown(); got != `{"to":"a"}{"to":"b"}` {
		t.Fatal("unchanged call was rewritten", got)
	}
	correct := func(a *v1.Action, arguments string) *v1.Action {
		next := proto.CloneOf(a)
		next.Status, next.Version = "approved", 2
		next.Proposal.Call.ArgumentsJson, next.Proposal.ArgsDigest = arguments, sum([]byte(arguments))
		return next
	}
	approved := correct(one, `{"to":"c"}`)
	if err := tr.apply([]*v1.Command{{Seq: tr.j.Seen + 1, Kind: "decision", Action: approved}}, tr.j.Seen+1); err != nil {
		t.Fatal(err)
	}
	if got := shown(); got != `{"to":"c"}{"to":"b"}` {
		t.Fatal("the model still sees the original arguments", got)
	}
	// Decisions on parallel calls arrive one by one.
	if err := tr.apply([]*v1.Command{{Seq: tr.j.Seen + 1, Kind: "decision", Action: correct(two, `{"to":"d"}`)}}, tr.j.Seen+1); err != nil {
		t.Fatal(err)
	}
	if got := shown(); got != `{"to":"c"}{"to":"d"}` {
		t.Fatal("the second correction was lost", got)
	}
	if first.ArgumentsJson != `{"to":"a"}` {
		t.Fatal("the saved answer changed", first.ArgumentsJson)
	}

	// A restarted worker compares its checkpoint with the host's copy.
	if !sameProposal(one, approved) {
		t.Fatal("a corrected call cannot be recovered")
	}
	moved := proto.CloneOf(approved)
	moved.Proposal.Target = "elsewhere"
	if sameProposal(one, moved) || sameProposal(approved, correct(approved, `{"to":"e"}`)) {
		t.Fatal("a decision can only change the arguments of a waiting call")
	}
}
