package worker

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// The host decides when a history has grown too long, writes the summary and
// stores it with the conversation. The worker schedules that request, counts
// it, and then continues on the history the host reports.
const compactionFeature = "compaction.v1"

// One request does one thing: take over a finished summary, shorten
// attachments or summarize. The host never asks for a step again after its
// summary, so this ceiling only bounds a host that breaks that promise.
const maxCompactions = 4

// compact asks the host to shorten the history of the step it has just handed
// back. Nothing here is an answer: a lost reply costs a summary, not the turn.
// The job therefore stays in the running phase and a successor asks again.
func (t *turn) compact(ctx context.Context, refused *v1.StreamModelRequest, out *compiler.Compiled) error {
	j, d := t.j, t.state
	d.DispatchSeq++
	j.Attempt = modelAttemptID(j.ClaimID, d.DispatchSeq)
	req := proto.CloneOf(refused)
	req.Messages = refused.Messages
	req.BaseDigest, req.RetainPrefix, req.EvidenceBase, req.AcceptEvidenceDelta = "", 0, nil, false
	req.AttemptId, req.Purpose = j.Attempt, "compaction"
	req.RequestKey = fmt.Sprintf("%s/%d/%d", j.Turn, req.IterationNo, d.DispatchSeq)
	req.PlanDigest = fingerprint([]byte(out.Digest + "/" + req.RequestKey))
	if err := t.checkpoint(running); err != nil {
		return err
	}
	started := time.Now()
	t.speed = loop.Speed{Start: started}
	run := &v1.RunRecord{IterationNo: req.IterationNo, Provider: req.Provider, Model: req.Model, AttemptId: j.Attempt, RequestKey: req.RequestKey, Digest: req.PlanDigest, StartedAtMs: started.UnixMilli(), Response: &v1.ModelMessage{Role: "assistant", Id: j.Attempt}}
	evidence := t.streamAttempt(ctx, req, run)
	if t.accessLost != nil {
		return t.accessLost
	}
	run.FinishedAtMs = max(run.StartedAtMs, time.Now().UnixMilli())
	d.UsedTokens = loop.Add(d.UsedTokens, loop.Counted(run.Usage))
	// A reply without text is the expected one here.
	if run.ErrorClass == "empty" {
		run.ErrorClass = ""
	} else if run.ErrorClass == "provider_error" && evidence.GetErrorClass() != "" {
		run.ErrorClass = evidence.ErrorClass
	}
	t.traceModel(req, run, evidence)
	if err := t.finishAttempt(run); err != nil {
		return err
	}
	if d.NextIntent != "model" || ctx.Err() != nil {
		return ctx.Err()
	}
	j.Reconcile = true
	return t.recheck(ctx, 0)
}

// replaceHistory continues on the history the host has rebuilt. Finished steps
// keep their records; those the new history already accounts for only leave the
// next request.
func (t *turn) replaceHistory(b *v1.HistoryBaseline) {
	old := t.history()
	retained := map[*v1.ModelMessage]bool{}
	for _, m := range old[min(t.privateFrom, len(old)):] {
		retained[m] = true
	}
	t.input.Baseline, t.input.Messages, t.input.CoveredIds = b.Digest, b.Messages, b.CoveredIds
	t.indexCovered()
	t.saved.rebased = true
	history := t.history()
	t.privateFrom = len(history)
	for t.privateFrom > 0 && retained[history[t.privateFrom-1]] {
		t.privateFrom--
	}
	t.prefix, t.prefixDigest = nil, ""
	t.usage = turnUsage{}
}

func (t *turn) indexCovered() {
	t.covered = make(map[string]bool, len(t.input.CoveredIds))
	for _, id := range t.input.CoveredIds {
		t.covered[id] = true
	}
}
