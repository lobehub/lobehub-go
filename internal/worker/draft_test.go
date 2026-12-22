package worker

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestSharedDraftRetainsVisiblePrefixOnly(t *testing.T) {
	old, next := sharedFixture(t)
	old.j.Attempt = "attempt-new"
	old.state.Pending = []*v1.ModelMessage{{Role: "user", Id: "second", Content: "reply"}}
	if err := old.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	next.input.LeaseTransfer.LastAttemptId = old.j.Attempt
	run := &v1.RunRecord{Model: "m", Provider: "p", AttemptId: old.j.Attempt, IterationNo: 1, StartedAtMs: time.Now().UnixMilli(),
		Response: &v1.ModelMessage{Role: "assistant", Reasoning: "never forwarded", Signature: "private", ToolCalls: []*v1.ToolCall{{Name: "write", ArgumentsJson: "{"}}}}
	var p draftProgress
	content := strings.Repeat("单", draftBytes)
	p.stage(old, run, content)
	p.stage(old, run, content+"more")
	if len(old.shared.drafts) != 1 {
		t.Fatal("did not cap draft writes")
	}
	item := <-old.shared.drafts
	ctx := context.Background()
	if err := old.shared.saveDraft(ctx, item); err != nil {
		t.Fatal(err)
	}
	if ttl, err := old.shared.db.PTTL(ctx, item.keys[2]).Result(); err != nil || ttl <= 0 || ttl > checkpointIdle {
		t.Fatal("draft outlived checkpoint", ttl, err)
	}
	importTurn(t, next)
	next.traceDraft()
	if next.state.NextIntent != "interrupted" || next.partial == nil || len(next.state.Runs) != 1 || len(next.state.Pending) > 0 || len(next.state.Runs[0].Inputs) != 1 {
		t.Fatal("missing interrupted attempt")
	}
	result := next.partial.Response
	if !utf8.ValidString(result.Content) || len(result.Content) > draftBytes || len(result.Content) < draftBytes-3 || result.Reasoning != "" || result.Signature != "" || len(result.ToolCalls) != 0 {
		t.Fatal("unverified draft fields restored")
	}
	if !next.j.TraceIncomplete || next.j.TraceSeq != 1 || next.j.TransferTrace != 0 || len(next.j.traceRecords) != 1 {
		t.Fatal("invalid evidence cursor")
	}
	var batch v1.TraceBatch
	if err := proto.Unmarshal(next.j.traceRecords[0].data[1:], &batch); err != nil || len(batch.Steps) != 1 {
		t.Fatalf("invalid draft trace batch: %v", err)
	}
	assertTraceIteration(t, batch.Steps[0], run.IterationNo, run.AttemptId)
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	next.retire(1)
	if err := next.shared.saveDraft(ctx, <-next.shared.drafts); err != nil {
		t.Fatal(err)
	}
	if err := old.shared.saveDraft(ctx, item); err != nil {
		t.Fatal(err)
	}
	if n := next.shared.db.Exists(ctx, item.keys[1:]...).Val(); n != 0 {
		t.Fatal("old draft or checkpoint survived acknowledgement")
	}
	if err := next.seal(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestSharedDraftRejectsStaleRevision(t *testing.T) {
	tr, next := sharedFixture(t)
	tr.j.Attempt = "prior"
	if err := tr.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	var p draftProgress
	p.stage(tr, &v1.RunRecord{IterationNo: 1, AttemptId: "prior", Response: &v1.ModelMessage{}}, "old output")
	if err := tr.shared.saveDraft(context.Background(), <-tr.shared.drafts); err != nil {
		t.Fatal(err)
	}
	tr.j.Attempt = "latest"
	if err := tr.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	next.input.LeaseTransfer.LastAttemptId = "latest"
	importTurn(t, next)
	if next.partial != nil || len(next.state.Runs) > 0 || next.state.NextIntent != "interrupted" {
		t.Fatal("cross-attempt draft leak")
	}
	tr.shared.db.Del(context.Background(), tr.shared.draftKeys(tr.j, 1)[2])
}
