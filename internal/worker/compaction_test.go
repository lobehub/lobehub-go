package worker

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func compactionHost(t *testing.T, scenario string) (*planHost, func(uint64)) {
	h, _, wake := newPlanHost(t, scenario)
	h.plan.Features = append(h.plan.Features, compactionFeature)
	h.history = []*v1.ModelMessage{{Id: "old", Role: "user", Content: strings.Repeat("fact ", 400)}, {Id: "older", Role: "assistant", Content: "noted"}}
	h.baseline = &v1.HistoryBaseline{Digest: "full", Messages: append(slices.Clone(h.history), &v1.ModelMessage{Id: "u", Role: "user", Content: "task"})}
	return h, wake
}

// summarize is what the host does between accepting a compaction request and
// answering it: the next Sync reports the shorter history.
func (h *planHost) summarize() *v1.HistoryBaseline {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.baseline = &v1.HistoryBaseline{Digest: "compacted", Messages: []*v1.ModelMessage{{Id: "group", Role: "user", Content: "summary"}, {Id: "u", Role: "user", Content: "task"}}}
	return h.baseline
}

func compacted(q *v1.StreamModelRequest, state string) *v1.StreamModelResponse {
	return &v1.StreamModelResponse{Complete: true, Usage: &v1.TokenUsage{TotalTokens: proto.Uint64(70)}, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: state}}
}

func messageIDs(messages []*v1.ModelMessage) (ids []string) {
	for _, m := range messages {
		ids = append(ids, m.Id)
	}
	return ids
}

func TestHistoryIsCompactedBeforeTheAnswer(t *testing.T) {
	h, wake := compactionHost(t, "tool")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		switch i {
		case 1:
			return rejection(q, "compaction_required", "not_sent")
		case 2:
			h.summarize()
			return compacted(q, "sent")
		}
		return nil
	}
	wake(1)
	await(t, h.done)
	h.awaitDiagnostics(t)
	h.mu.Lock()
	defer h.mu.Unlock()
	result := h.submitted[0].GetResult()
	// The last step is asked twice because this host always misses its cache.
	if result.FinishReason != "stop" || len(result.Runs) != 2 || len(h.input) != 5 || h.acquisitions != 1 {
		t.Fatalf("reason=%s iterations=%d requests=%d", result.FinishReason, len(result.Runs), len(h.input))
	}
	refused, summary, answer, last := h.input[0], h.input[1], h.input[2], h.input[4]
	if summary.Purpose != "compaction" || refused.Purpose != "" || answer.Purpose != "" {
		t.Fatal("the summary was not requested as such", summary.Purpose)
	}
	if summary.SystemRole != refused.SystemRole || !proto.Equal(summary.Plan, refused.Plan) || !slices.EqualFunc(summary.Messages, refused.Messages, func(a, b *v1.ModelMessage) bool { return proto.Equal(a, b) }) {
		t.Fatal("the summary did not cover the refused request")
	}
	ids := map[string]bool{}
	for _, q := range h.input[:3] {
		if q.IterationNo != 1 {
			t.Fatal("compaction consumed a step")
		}
		for _, id := range []string{q.AttemptId, q.PlanDigest, q.RequestKey} {
			if id == "" || ids[id] {
				t.Fatal("reused a dispatch identity", id)
			}
			ids[id] = true
		}
	}
	if got := messageIDs(answer.Messages); !slices.Equal(got, []string{"group", "u"}) || answer.BaseDigest != "" {
		t.Fatal("answered on the old history", got)
	}
	// From here on requests only append, so the provider can reuse its cache.
	for i, m := range answer.Messages {
		if !proto.Equal(m, last.Messages[i]) {
			t.Fatal("the compacted history changed on the next request")
		}
	}
	if len(last.Messages) != 4 || result.Runs[0].AttemptId != answer.AttemptId || len(result.Runs[0].Inputs) != 0 {
		t.Fatal("the summary became part of the answer", messageIDs(last.Messages))
	}
	if len(h.traces) != 5 {
		t.Fatal("missing trace of the compaction", len(h.traces))
	}
	if !strings.Contains(string(h.traces[1].Payload), `"purpose":"compaction"`) || strings.Contains(string(h.traces[2].Payload), `"purpose"`) {
		t.Fatal("the trace does not tell the compaction from an answer")
	}
}

// Without a summary the step continues on its full history.
func TestFailedCompactionStillAnswers(t *testing.T) {
	h, wake := compactionHost(t, "failed-summary")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		switch i {
		case 1:
			return rejection(q, "compaction_required", "not_sent")
		case 2:
			return compacted(q, "unknown")
		}
		return nil
	}
	wake(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	if result := h.submitted[0].GetResult(); result.OutputText != "answer" || len(h.input) != 3 || len(h.input[2].Messages) != 3 {
		t.Fatal("a failed summary ended the turn", result.FinishReason, len(h.input))
	}
}

func TestCompactionCannotLoop(t *testing.T) {
	h, wake := compactionHost(t, "endless")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if q.Purpose != "" {
			return compacted(q, "not_sent")
		}
		return rejection(q, "compaction_required", "not_sent")
	}
	wake(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	if result := h.submitted[0].GetResult(); result.FinishReason != "error" || len(h.input) > 2*maxCompactions+1 {
		t.Fatal("unbounded compaction", result.FinishReason, len(h.input))
	}
}

// The host wrote the summary, but this worker lost its turn before it could
// save the new history. The next owner takes the history from the host.
func TestCompactedHistorySurvivesALostSync(t *testing.T) {
	h, wake := compactionHost(t, "lost-sync")
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		switch i {
		case 1:
			return rejection(q, "compaction_required", "not_sent")
		case 2:
			h.summarize()
			failed := false
			h.mu.Lock()
			h.syncHook = func() (*v1.SyncResponse, error) {
				if failed {
					return nil, nil
				}
				failed = true
				return nil, connect.NewError(connect.CodeUnavailable, errors.New("host restarting"))
			}
			h.mu.Unlock()
			return compacted(q, "sent")
		}
		return nil
	}
	wake(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	result := h.submitted[0].GetResult()
	if result.OutputText != "answer" || len(h.input) != 3 || h.acquisitions != 2 {
		t.Fatal("the turn did not continue", result.FinishReason, len(h.input), h.acquisitions)
	}
	if got := messageIDs(h.input[2].Messages); !slices.Equal(got, []string{"group", "u"}) {
		t.Fatal("the next owner used the old history", got)
	}
}

func TestStopEndsACompaction(t *testing.T) {
	h, wake := compactionHost(t, "stop")
	asked := make(chan struct{})
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if i == 1 {
			return rejection(q, "compaction_required", "not_sent")
		}
		close(asked)
		return nil // the host holds the request until it is cancelled
	}
	wake(1)
	await(t, asked)
	h.mu.Lock()
	h.commands = []*v1.Command{{Seq: 2, Kind: "stop", CommandId: "stop"}}
	h.mu.Unlock()
	wake(2)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	if result := h.submitted[0].GetResult(); result.FinishReason != "stopped" || len(h.input) != 2 {
		t.Fatal("stop did not reach the compaction", result.FinishReason, len(h.input))
	}
}

// signedStep is a finished step: a call with provider-private state and the
// result the following step read.
func signedStep(tr *turn, id string) {
	i := uint32(len(tr.state.Runs) + 1)
	tr.state.DispatchSeq++
	tr.state.Runs = append(tr.state.Runs, &v1.RunRecord{IterationNo: i, AttemptId: id, Inputs: tr.state.Pending, Response: &v1.ModelMessage{
		Id: id, Role: "assistant", Provider: "p", RouteRef: "p/m", Signature: "signed-" + id, ToolCalls: []*v1.ToolCall{{Id: "call-" + id, Name: "read", ArgumentsJson: "{}"}},
	}})
	tr.state.Pending = []*v1.ModelMessage{{Id: "action-" + id + "/3", Role: "tool", ParentId: id, ToolCallId: "call-" + id, Content: "result"}}
}

func TestCompactedStepsKeepTheirRecordsAcrossTakeover(t *testing.T) {
	old := localJournal(t)
	old.input.Baseline = "full"
	signedStep(old, "a1")
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	signedStep(old, "a2")
	old.replaceHistory(&v1.HistoryBaseline{Digest: "compacted", Messages: []*v1.ModelMessage{{Id: "group", Role: "user", Content: "summary"}, {Id: "u", Role: "user", Content: "task"}}, CoveredIds: []string{"a1", "action-a1/3"}})
	want := []string{"group", "u", "a2", "action-a2/3"}
	if got := messageIDs(old.history()); !slices.Equal(got, want) {
		t.Fatal("covered steps stayed in the request", got)
	}
	// The retained step was answered by this route. Its state stays valid.
	if old.privateFrom != 2 {
		t.Fatal("lost or invented provider state", old.privateFrom)
	}
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	next := reopenLocal(t, old)
	if got := messageIDs(next.history()); !slices.Equal(got, want) || len(next.state.Runs) != 2 || next.input.Baseline != "compacted" {
		t.Fatal("takeover lost the compacted history", got, len(next.state.Runs))
	}
	signedStep(next, "a3")
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if got := messageIDs(reopenLocal(t, next).history()); !slices.Equal(got, append(want, "a3", "action-a3/3")) {
		t.Fatal("later steps did not append", got)
	}
}
