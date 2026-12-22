package worker

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

func TestChildContinuationAndReceiptRace(t *testing.T) {
	for _, scenario := range []string{"foreground", "background", "device"} {
		t.Run(scenario, func(t *testing.T) {
			tr := localJournal(t)
			executor := "child"
			if scenario == "device" {
				executor = "device"
			}
			tr.input.Plan.Tools = []*v1.ToolDefinition{{Name: "lookup", Executor: executor}, {Name: "write", Executor: "adapter"}}
			addLocalRun(tr, 1)
			run := tr.state.Runs[0]
			call := fakeCall("provider-call")
			run.Response.ToolCalls = []*v1.ToolCall{call}
			run.ActionIds = []string{"action"}
			a := &v1.Action{Proposal: &v1.Proposal{ActionId: "action", Call: call, AttemptId: run.AttemptId, DeadlineMs: 100}, Status: "claimed", Executor: executor, WaitInTurn: scenario == "foreground", Version: 3}
			tr.action(a)
			tr.state.NextIntent = "actions"
			if err := tr.collect(run); err != nil {
				t.Fatal(err)
			}
			if scenario != "background" {
				if tr.j.Phase != parking || len(tr.state.Pending) != 0 {
					t.Fatalf("foreground or device did not park: %s", tr.j.Phase)
				}
				var park v1.ParkRequest
				if err := proto.Unmarshal(tr.j.Park, &park); err != nil || len(park.WaitFor) != 1 || park.WaitFor[0] != "action" {
					t.Fatal("missing durable wait")
				}
				return
			}
			if tr.j.Phase != running || tr.state.NextIntent != "model" || len(tr.state.Pending) != 1 || !strings.Contains(tr.state.Pending[0].Content, `"state":"running"`) {
				t.Fatal("background child blocked parent")
			}
			other := &v1.Action{Proposal: &v1.Proposal{ActionId: "other", AttemptId: run.AttemptId, DeadlineMs: 100, Call: &v1.ToolCall{Id: "other", Name: "write", ArgumentsJson: "{}"}}, Status: "approved", Executor: "adapter", Version: 1}
			list := []*v1.Action{a, other}
			if batch, err := loop.Batch(list, tr.definitions(), 1, 1); err != nil || len(batch) != 1 || batch[0] != other {
				t.Fatal("background activity consumed a parent executor slot")
			}
			other.Proposal.Call.DependsOn = []string{call.Id}
			if batch, err := loop.Batch(list, tr.definitions(), 1, 1); err != nil || len(batch) != 0 {
				t.Fatal("dependent action ran before child completion")
			}
			tr = reopenLocal(t, tr)
			run = tr.state.Runs[0]
			done := proto.CloneOf(a)
			done.Version++
			done.Status = "completed"
			done.Receipt = &v1.Receipt{Status: "completed", ResultJson: `{"content":"completed task"}`}
			if err := tr.apply([]*v1.Command{{Seq: 2, Kind: "receipt", Action: done}}, 2); err != nil {
				t.Fatal(err)
			}
			if !tr.actionChange {
				t.Fatal("inbox update not observed")
			}
			for i := 0; i < 2; i++ {
				if err := tr.collect(run); err != nil {
					t.Fatal(err)
				}
				in := tr.state.Pending
				if len(in) != 2 || in[0].Role != "tool" || !strings.Contains(in[0].Content, "running") || in[1].Role != "user" || !strings.Contains(in[1].Content, "completed task") {
					t.Fatal("duplicated or reordered receipt", len(in))
				}
			}
			if batch, err := loop.Batch([]*v1.Action{done, other}, tr.definitions(), 1, 1); err != nil || len(batch) != 1 {
				t.Fatal("dependent action not released")
			}
		})
	}
}
