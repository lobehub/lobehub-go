package worker

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Exercise 816 synthetic model records and 13 cold owner transfers using the
// same Redis checkpoint and lease paths as the scheduler. These byte counts
// cover new recovery segments, not network framing, database WAL or billing.
func TestRedisLongTurnTransfer(t *testing.T) {
	tr := localJournal(t)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var restoreTime time.Duration
	transfers, maxBytes := 0, 0
	for n := 1; n <= 816; n++ {
		if n > 1 {
			prior := fmt.Sprintf("action-%d", n-1)
			tr.state.Pending = []*v1.ModelMessage{{Role: "tool", Id: prior + "/3", ToolCallId: "tool", Name: "read", Content: "receipt"}}
		}
		addLocalRun(tr, 2048)
		current := tr.state.Runs[n-1]
		id := fmt.Sprintf("action-%d", n)
		p := &v1.Proposal{ActionId: id, OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn, DispatchId: "d-" + id, AttemptId: current.AttemptId, IterationNo: uint32(n),
			Call: &v1.ToolCall{Id: "tool", Name: "read", ArgumentsJson: "{}"}}
		rec := &v1.Receipt{ActionId: id, DispatchId: p.DispatchId, Status: "completed", StartedAtMs: 3, FinishedAtMs: 5, ResultJson: `{"content":"receipt"}`}
		rec.ResultDigest = sum([]byte(rec.ResultJson))
		current.ActionIds = []string{id}
		current.Response.ToolCalls = []*v1.ToolCall{p.Call}
		tr.action(&v1.Action{Proposal: p, Version: 3, Receipt: rec, Status: "completed"})
		if n <= 814 {
			tr.j.ProgressThrough = uint32(n)
		}
		delta, err := tr.changes()
		if err != nil || len(delta.parts) != 3 {
			t.Fatal("rewrote previous iterations", n, err, len(delta.parts))
		}
		payload := 0
		for _, p := range delta.parts {
			payload += len(p.value)
		}
		maxBytes = max(maxBytes, payload)
		if payload > 4096 {
			t.Fatal("growing checkpoint payload", n, payload)
		}
		used := tr.referencedActions([]*v1.RunRecord{current}, nil)
		if len(used) != min(n, 2) {
			t.Fatalf("iteration %d uploaded %d prior actions", n, len(used))
		}
		if err = tr.checkpoint(running); err != nil {
			t.Fatal("save failed", n, err)
		}
		switch n {
		case 1, 3, 20, 50, 200, 300, 400, 500, 816:
			t.Logf("step=%d payloadBytes=%d deltaParts=%d referencedActions=%d", n, payload, len(delta.parts), len(used))
		}
		if n%60 == 0 {
			old := tr
			expireOwner(t, old)
			cold := time.Now()
			tr = &turn{Service: testScheduler(t, old.cfg)}
			if err = reloadOwner(t, tr); err != nil {
				t.Fatal("cold transfer", n, err)
			}
			restoreTime += time.Since(cold)
			transfers++
			if tr.store.workerID == old.store.workerID || tr.j.Epoch != old.j.Epoch+1 || len(tr.state.Runs) != n || len(tr.input.Recovery.Actions) != n ||
				!proto.Equal(tr.state.Runs[n-1], current) || !proto.Equal(tr.input.Recovery.Actions[n-1].Receipt, rec) {
				t.Fatal("lost history or identity across transfer", n)
			}
			if err = old.checkpoint(running); !errors.Is(err, errSuperseded) {
				t.Fatal("old owner could still write", err)
			}
		}
	}
	tr.state.NextIntent = "interrupted"
	if err := tr.seal(t.Context()); err != nil {
		t.Fatal(err)
	}
	var commit v1.CommitRequest
	if err := proto.Unmarshal(tr.j.Commit, &commit); err != nil {
		t.Fatal(err)
	}
	result := commit.GetResult()
	if transfers != 13 || len(result.Runs) != 2 || result.Runs[0].IterationNo != 815 || result.Runs[1].IterationNo != 816 ||
		len(result.Actions) != 3 || result.FinishReason != "interrupted" || len(tr.j.Commit) > 12<<10 || !strings.Contains(result.ToolUsageJson, `"totalCalls":816`) {
		t.Fatal("unacknowledged iterations or cumulative usage lost on interrupted seal")
	}
	t.Logf("transfers=%d maxPayloadBytes=%d interruptedCommitBytes=%d elapsed=%v restoreTime=%v", transfers, maxBytes, len(tr.j.Commit), time.Since(start), restoreTime)
}
