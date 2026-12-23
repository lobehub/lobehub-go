package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func (t *turn) history() []*v1.ModelMessage {
	messages := make([]*v1.ModelMessage, 0, len(t.input.Messages)+len(t.state.Runs)*2+len(t.state.Pending))
	messages = append(messages, t.input.Messages...)
	add := func(live ...*v1.ModelMessage) {
		for _, m := range live {
			if m != nil && !t.covered[m.Id] {
				messages = append(messages, m)
			}
		}
	}
	for _, run := range t.state.Runs {
		add(run.Inputs...)
		add(t.response(run))
	}
	add(t.state.Pending...)
	return messages
}

// response is the answer as the model reads it back. A person can correct the
// arguments of a call before approving it. The call then ran with those, so the
// model must see them too. The saved run keeps what the model wrote.
func (t *turn) response(run *v1.RunRecord) *v1.ModelMessage {
	if m := t.corrected[run.AttemptId]; m != nil {
		return m
	}
	var m *v1.ModelMessage
	for _, id := range run.ActionIds {
		index, ok := t.actionIndex[id]
		if !ok {
			continue
		}
		call := t.input.Recovery.Actions[index].GetProposal().GetCall()
		for i, c := range run.Response.GetToolCalls() {
			if c.Id != call.GetId() || c.Name != call.GetName() || c.ArgumentsJson == call.GetArgumentsJson() {
				continue
			}
			if m == nil {
				m = proto.CloneOf(run.Response)
			}
			m.ToolCalls[i].ArgumentsJson = call.ArgumentsJson
		}
	}
	if m == nil {
		return run.Response
	}
	if t.corrected == nil {
		t.corrected = map[string]*v1.ModelMessage{}
	}
	t.corrected[run.AttemptId] = m
	return m
}

// sameProposal allows the one change a decision can make to a waiting call.
func sameProposal(saved, next *v1.Action) bool {
	if saved.Status != "pending" || next.Version == saved.Version {
		return proto.Equal(saved.Proposal, next.Proposal)
	}
	p := proto.CloneOf(next.Proposal)
	p.Call.ArgumentsJson, p.ArgsDigest = saved.Proposal.Call.ArgumentsJson, saved.Proposal.ArgsDigest
	return proto.Equal(saved.Proposal, p)
}

func (t *turn) contextPanel(ctx context.Context, req *v1.StreamModelRequest, run *v1.RunRecord, disposition string, blocked map[string]any) {
	estimate := t.compiled.Estimate
	panel := compiler.Panel(estimate, req.AttemptId, run.StartedAtMs, run.Usage, disposition)
	if blocked != nil {
		panel["blocked"] = blocked
	}
	if disposition == "sent" {
		if n := t.speed.EstimatedOutput(); n > 0 && (!loop.ProviderUsage(run.Usage) || run.Usage.OutputTokens == nil) {
			values, ok := panel["usage"].(map[string]any)
			if !ok {
				values = map[string]any{"source": "estimated"}
				panel["usage"] = values
			}
			values["estimatedOutputTokens"] = n
		}
		panel["usageSummary"] = t.usage.totals.panel()
		if t.usage.prediction != nil {
			panel["calibration"] = t.usage.prediction
		}
	}
	if speed := t.speed.Panel(run.ErrorClass != ""); speed != nil {
		panel["speed"] = speed
	}
	raw, _ := json.Marshal(panel)
	t.attemptPanel = string(raw)
	// The last confirmed request is a fact. Preparation and transport
	// ambiguity belong only to this attempt's diagnostics.
	if disposition != "sent" && disposition != "rejected" {
		return
	}
	t.contextJSON = t.attemptPanel
	t.view.mu.Lock()
	t.view.data.ContextJson = t.contextJSON
	t.view.mu.Unlock()
	t.view.emit(ctx, t.pub, t.j, "context.updated", req.AttemptId, t.j.ViewSeq+1, panel)
}

func (t *turn) compile(in compiler.Input) (*compiler.Compiled, string, error) {
	defer t.elapsed(mCompile, time.Now())
	var pending uint32
	for _, a := range t.input.Recovery.Actions {
		switch a.Status {
		case "pending", "approved", "claimed":
			pending++
		}
	}
	// Fill a local copy at dispatch so no history or grants survive Sync.
	in.Plan, in.System, in.History = t.input.Plan, t.input.SystemRole, t.history()
	in.PrivateFrom, in.Prefix = t.privateFrom, t.prefix
	limit := t.limit()
	if limit != "" {
		// The closing answer has no tools, so their instructions leave too.
		in.Plan = proto.CloneOf(in.Plan)
		in.Plan.Tools = nil
	}
	out, err := t.engine.Compile(in)
	if err == nil {
		t.privateFrom = out.PrivateFrom
		out.Estimate.PendingActions = pending
		if limit != "" {
			out.Messages = ask(out.Messages)
			out.Digest = fingerprint([]byte(out.Digest + "\n" + closingPrompt))
		}
	}
	return out, limit, err
}

func modelAttemptID(claimID string, seq uint64) string {
	return fmt.Sprintf("attempt-%s-%d", claimID, seq)
}

// An iteration can have several model attempts: a refused request is repaired,
// and an outage is retried like the legacy engine does. Every dispatch is fenced
// before I/O and appears separately in the diagnostic log and cost ledger.
func (t *turn) model(ctx context.Context) error {
	j, d := t.j, t.state
	// Retry ceilings apply across the entire iteration. Fallbacks are valid only
	// on the plan that rejected the request.
	var policy loop.Policy
	var retry compiler.Input
	iterationNo := uint32(len(d.Runs) + 1)
	compactions := 0
	t.actionChange = false
	for {
		authorized := t.input.Plan
		out, limit, err := t.compile(retry)
		if err != nil {
			d.NextIntent = "invalid_context"
			if errors.Is(err, compiler.ErrRequiredMaterial) {
				d.NextIntent = "required_material"
			}
			return t.checkpoint(running)
		}
		preparing := time.Now()
		t.compiled = out
		route := out.Plan.Route
		d.DispatchSeq++
		j.Attempt = modelAttemptID(j.ClaimID, d.DispatchSeq)
		key := fmt.Sprintf("%s/%d/%d", j.Turn, iterationNo, d.DispatchSeq)
		req := &v1.StreamModelRequest{TurnId: j.Turn, Epoch: j.Epoch, AttemptId: j.Attempt, Provider: route.Provider, Model: route.Model, SystemRole: out.System, Messages: out.Messages, IterationNo: iterationNo, Plan: out.Plan, RequestKey: key, PlanDigest: fingerprint([]byte(out.Digest + "/" + key))}
		run := &v1.RunRecord{IterationNo: iterationNo, Provider: route.Provider, Model: route.Model, AttemptId: j.Attempt, RequestKey: key, Digest: req.PlanDigest, Inputs: d.Pending, Response: &v1.ModelMessage{Role: "assistant", Id: j.Attempt, Provider: route.Provider, RouteRef: route.RouteRef}}
		run.ContextAccountingJson = t.accounting.JSON(req)
		run.Adopted = j.adopted(run.Inputs)
		j.AttemptDigest = req.RequestKey + "\n" + req.PlanDigest
		if err = t.checkpoint(dispatched); err != nil {
			return err
		}
		t.inflightInputs, d.Pending = run.Inputs, nil
		t.shown = out.Plan.Tools
		t.view.text(j.Attempt, "")
		run.StartedAtMs = time.Now().UnixMilli()
		message := map[string]any{"id": j.Assistant, "role": "assistant", "parentId": j.Source, "createdAt": run.StartedAtMs}
		if j.Scope != "visitor" {
			message["model"], message["provider"] = req.Model, req.Provider
		}
		t.publishStart(ctx, &outbound{j.Attempt + "-start", event(j, "stream_start", map[string]any{"attemptId": j.Attempt, "assistantMessage": message}, run.StartedAtMs)})
		t.speed = loop.Speed{Start: time.Now()}
		t.observe(mDispatch, t.speed.Start.Sub(preparing))
		evidence := t.streamAttempt(ctx, req, run)
		t.inflightInputs = nil
		if t.accessLost != nil {
			return t.accessLost
		}
		ended := time.Now()
		run.FinishedAtMs = max(run.StartedAtMs, ended.UnixMilli())
		t.observe(mModelTotal, ended.Sub(t.speed.Start))
		first, visible, last := t.speed.Boundaries()
		if !first.IsZero() {
			t.observe(mFirstToken, first.Sub(t.speed.Start))
		}
		if !visible.IsZero() {
			t.observe(mFirstVisible, visible.Sub(t.speed.Start))
		}
		if !last.IsZero() {
			t.observe(mModelTail, ended.Sub(last))
		}
		d.UsedTokens = loop.Add(d.UsedTokens, loop.Counted(run.Usage))
		disposition := evidence.GetDisposition()
		if disposition == "" {
			disposition = "unknown"
		}
		if run.Response.Content != "" || run.Response.Reasoning != "" || len(run.Response.ToolCalls) > 0 || run.Usage != nil || len(run.FileIds) > 0 {
			disposition = "sent"
		}
		decision := policy.After(run, evidence)
		if limit == "" && refusedEmpty(run) && t.overtime() {
			// The time limit passed before the host admitted this request.
			decision = loop.Decision{Retry: true}
		}
		if run.ErrorClass == "provider_error" && evidence.GetErrorClass() != "" {
			run.ErrorClass = evidence.ErrorClass
		}
		if disposition == "sent" {
			t.usage.record(req, run, evidence, out.Estimate, t.speed.EstimatedOutput(), &t.metrics.usage)
		}
		var blocked map[string]any
		if disposition == "rejected" && run.ErrorClass == "context_length_exceeded" && d.NextIntent != "stopped" {
			blocked = overflowPanel(evidence, route)
		}
		t.contextPanel(ctx, req, run, disposition, blocked)
		t.traceModel(req, run, evidence)
		if err = t.finishAttempt(run); err != nil {
			return err
		}
		replaced := !proto.Equal(authorized.Versions, t.input.Plan.Versions) || !proto.Equal(authorized.Route, t.input.Plan.Route)
		if replaced {
			// A replacement can arrive while this old request is streaming.
			t.usage = turnUsage{}
		}
		if run.ErrorClass == "unsupported_tool_delta" && decision.Retry {
			if !slices.Contains(out.Plan.Features, compiler.ToolAnchorFeature) || len(out.Plan.Tools) == 0 {
				decision.Retry = false
			} else {
				// The rejected attempt did not extend the provider history.
				// Recompile the same authorized definitions at the top level.
				t.prefix, t.prefixDigest = nil, ""
				t.usage = turnUsage{}
			}
		}
		if j.Scope != "visitor" {
			_ = t.pub.Publish(ctx, j.Attempt+"-end", event(j, "stream_end", map[string]any{"attemptId": j.Attempt, "messageId": j.Assistant, "finishReason": run.FinishReason}, run.FinishedAtMs))
		}
		if run.ErrorClass == "compaction_required" && compactions < maxCompactions && d.NextIntent == "model" && ctx.Err() == nil {
			compactions++
			d.Pending = append(run.Inputs, d.Pending...)
			if err = t.compact(ctx, req, out); err != nil {
				return err
			}
			if d.NextIntent != "model" || j.FollowUps || t.actionChange {
				return t.checkpoint(running)
			}
			if !proto.Equal(authorized.Route, t.input.Plan.Route) || !proto.Equal(authorized.Versions, t.input.Plan.Versions) {
				retry = compiler.Input{}
			}
			continue
		}
		if !decision.Retry || d.NextIntent == "stopped" || ctx.Err() != nil {
			d.Runs = append(d.Runs, run)
			// A Sync can update the plan while this request is streaming.
			// This response was absent from history at that earlier fence.
			if retry.Portable || replaced {
				t.privateFrom = len(t.history())
				t.prefix, t.prefixDigest = nil, ""
			}
			d.NextIntent = loop.NextIntent(d.NextIntent == "stopped", t.actionChange, run, len(d.Pending))
			if d.NextIntent == "error" && disposition == "rejected" && run.ErrorClass == "context_length_exceeded" {
				d.NextIntent = "context_budget"
			}
			if limit != "" {
				t.conclude(run, limit)
			}
			// Durable response first. The next boundary can now adopt an
			// input, register the group or atomically seal this exact result.
			return t.checkpoint(running)
		}
		// Keep the original inputs ahead of steers accepted while streaming.
		t.metrics.modelRetries.Add(1)
		// The failed attempt is over, so another worker may continue from here.
		d.Pending = append(run.Inputs, d.Pending...)
		if err = t.checkpoint(running); err != nil {
			return err
		}
		j.Reconcile = decision.Refresh
		if err = t.recheck(ctx, decision.Delay); err != nil {
			return err
		}
		if d.NextIntent != "model" || j.FollowUps || t.actionChange {
			return t.checkpoint(running)
		}
		if decision.Refresh && proto.Equal(out.Plan.Versions, t.input.Plan.Versions) {
			d.NextIntent = "plan_changed"
			return t.checkpoint(running)
		}
		if !proto.Equal(authorized.Route, t.input.Plan.Route) || !proto.Equal(authorized.Versions, t.input.Plan.Versions) {
			retry = compiler.Input{}
			continue
		}
		switch run.ErrorClass {
		case "unsupported_feature":
			retry.Portable = true
		case "unsupported_tool_delta":
			retry.FullTools = true
		}
	}
}

func (t *turn) recheck(ctx context.Context, delay time.Duration) error {
	end := time.Now().Add(delay)
	if deadline := time.UnixMilli(t.input.Plan.Budget.DeadlineMs); time.Now().Before(deadline) && deadline.Before(end) {
		// The closing answer does not wait for the rest of a longer delay.
		end = deadline
	}
	for {
		wait := min(time.Until(end), t.nextRenewal())
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-t.signal:
				timer.Stop()
			case <-timer.C:
			}
		}
		if err := t.sync(ctx); err != nil {
			return err
		}
		if t.state.NextIntent != "model" {
			return nil
		}
		if reason := t.limit(); reason == "budget" {
			t.state.NextIntent = reason
			return nil
		}
		if !time.Now().Before(end) {
			return nil
		}
	}
}

type frameResult struct {
	msg *v1.StreamModelResponse
	err error
}

func (t *turn) streamFrames(ctx context.Context, input *v1.StreamModelRequest) <-chan frameResult {
	frames := make(chan frameResult, 4)
	go func() {
		defer close(frames)
		stream, err := t.adapter.StreamModel(ctx, request(input, t.cfg.ServiceToken))
		if err == nil {
			defer stream.Close()
			for stream.Receive() {
				select {
				case frames <- frameResult{msg: stream.Msg()}:
				case <-ctx.Done():
					return
				}
			}
			err = stream.Err()
		}
		if err != nil {
			select {
			case frames <- frameResult{err: err}:
			case <-ctx.Done():
			}
		}
	}()
	return frames
}

// Prefix hits only reduce transport. The full request digest and all
// authorization checks are identical, including after a cold-adapter miss.
func (t *turn) compactRequest(req *v1.StreamModelRequest) *v1.StreamModelRequest {
	// Keep the evidence cursor on the full request as well. A cold adapter
	// (or cache miss retry) always receives every message, and may return a
	// trace suffix only after checking the current sanitized projection.
	if c := t.state.GetEvidenceBase(); c != nil && t.j.TracePrefix != "" && req.Plan.GetTracePolicy() == "full" &&
		!t.j.TraceIncomplete && t.traceDigest == c.RequestDigest && t.traceCount == int(c.Count) {
		req.EvidenceBase, req.AcceptEvidenceDelta = c, true
	}
	if t.prefixDigest == "" || len(t.prefix) == 0 {
		return req
	}
	n := 0
	for n < min(len(t.prefix), len(req.Messages)) && t.prefix[n] == req.Messages[n] {
		n++
	}
	if n == 0 {
		return req
	}
	out := &v1.StreamModelRequest{}
	// Copy scalars via a shallow message with no shared protobuf state.
	out.TurnId, out.Epoch, out.AttemptId = req.TurnId, req.Epoch, req.AttemptId
	out.Provider, out.Model, out.SystemRole = req.Provider, req.Model, req.SystemRole
	out.IterationNo, out.RequestKey, out.PlanDigest = req.IterationNo, req.RequestKey, req.PlanDigest
	out.Messages, out.Plan, out.Purpose = req.Messages[n:], req.Plan, req.Purpose
	out.BaseDigest, out.RetainPrefix = t.prefixDigest, uint32(n)
	out.EvidenceBase = req.EvidenceBase
	out.AcceptEvidenceDelta = req.AcceptEvidenceDelta || n == len(t.prefix) && t.j.TracePrefix != "" && req.Plan.TracePolicy == "full" &&
		t.traceDigest == t.prefixDigest && t.traceCount > 0 && !t.j.TraceIncomplete
	return out
}

// The adapter emits a definitive refusal in a single terminal frame. A
// reference to an earlier frame or a response with dispatch metadata cannot
// prove that a request never left the host. A provider's actual rejection
// can, however, carry its request ID and dispatch time.
func boundRejection(req *v1.StreamModelRequest, f *v1.StreamModelResponse) bool {
	e := f.Evidence
	if e == nil || req.PlanDigest == "" || e.Digest != req.PlanDigest || e.ErrorClass == "" ||
		f.Seq != 1 || !f.Complete || f.FinishReason != "" && f.FinishReason != "error" ||
		f.Usage != nil || f.TextDelta != "" || f.ReasoningDelta != "" {
		return false
	}
	return e.Disposition == "rejected" || (e.Disposition == "not_sent" && e.DispatchedAtMs == 0 && e.UpstreamId == "")
}

// A terminal Connect frame ends generation. Only usage snapshots may
// follow. An adapter that never sends EOF must not hold a lease for the
// remaining lifetime of an otherwise finished turn.
const modelTailTimeout = 2 * time.Second

func usageOnly(f *v1.StreamModelResponse) bool {
	return f.Usage != nil && proto.Size(f) <= maxOutputBytes &&
		proto.Equal(f, &v1.StreamModelResponse{AttemptId: f.AttemptId, Seq: f.Seq, Usage: f.Usage, MetadataJson: f.MetadataJson, SearchJson: f.SearchJson, FileIds: f.FileIds, ContextAccountingJson: f.ContextAccountingJson})
}

func (t *turn) streamAttempt(parent context.Context, req *v1.StreamModelRequest, run *v1.RunRecord) *v1.RequestEvidence {
	// The time limit applies between steps. It never cuts an answer short.
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	j := t.j
	var content, reasoning strings.Builder
	var draft draftProgress
	var tokens compiler.TextCounter
	var seq uint64
	var evidence, rejection *v1.RequestEvidence
	var pendingTool *v1.StreamModelResponse
	var tail *time.Timer
	var tailDeadline <-chan time.Time
	defer func() {
		if tail != nil {
			tail.Stop()
		}
	}()
	host := t.attend()
	defer host.timer.Stop()
	live := &textStream{turn: t}
	defer func() {
		t.resumeLive(ctx)
		live.flush(ctx, content.String())
		run.Response.Content = content.String()
		run.Response.Reasoning = reasoning.String()
		t.view.text(j.Attempt, run.Response.Content)
	}()
	candidate := t.compactRequest(req)
	authorized, miss := t.input.Plan, false
	frames := t.streamFrames(ctx, candidate)
	complete := false
	run.FinishReason, run.ErrorClass = "interrupted", "incomplete"
	for {
		select {
		case <-ctx.Done():
			return evidence
		case <-tailDeadline:
			return evidence
		case update := <-t.updates():
			t.toolProgress(ctx, update)
		case conn := <-t.pub.reopened():
			t.relive(ctx, conn)
			live.flush(ctx, content.String())
		case <-t.signal:
			if t.store.target(j) > j.Seen && !host.refresh(ctx, parent) {
				return evidence
			}
		case <-host.timer.C:
			if !host.refresh(ctx, parent) {
				return evidence
			}
		case frame, ok := <-frames:
			if !ok {
				if ctx.Err() != nil {
					return evidence
				}
				if rejection != nil {
					if run.Usage != nil {
						return nil
					}
					// The stream ended cleanly without contradicting the refusal.
					run.ErrorClass = "provider_error"
					return rejection
				}
				if miss {
					if authorized != t.input.Plan {
						return nil
					}
					tail.Stop()
					tail, tailDeadline = nil, nil
					candidate, seq, miss = req, 0, false
					frames = t.streamFrames(ctx, req)
					continue
				}
				if pendingTool != nil {
					run.Response.ToolCalls = pendingTool.ToolCalls
					run.Response.Signature = pendingTool.ReasoningSignature
					run.FinishReason, run.ErrorClass = pendingTool.FinishReason, ""
				}
				if complete && run.ErrorClass == "" {
					t.engine.AcceptCatalog(t.compiled, req.AttemptId)
					if proto.Equal(req.Plan.Versions, t.input.Plan.Versions) {
						t.prefix, t.prefixDigest = req.Messages, req.PlanDigest
					}
				}
				return evidence
			}
			f := frame.msg
			if frame.err != nil {
				// After a terminal frame the outcome is contradictory, not lost.
				if !complete && rejection == nil && !miss && !errors.Is(frame.err, context.Canceled) {
					run.ErrorClass = "transport"
					if code := connect.CodeOf(frame.err); settled(frame.err) || code == connect.CodeUnauthenticated || code == connect.CodeUnimplemented || code == connect.CodeResourceExhausted {
						run.ErrorClass = "adapter_refused"
					}
				}
				return evidence
			}
			if f.AttemptId != req.AttemptId || f.Seq != seq+1 {
				run.ErrorClass = "sequence"
				return evidence
			}
			seq = f.Seq
			if seq == 1 && req.Purpose == "" && f.Evidence.GetErrorClass() != "cache_miss" && !host.mark(ctx) {
				return evidence
			}
			if proto.Size(f)-len(f.Evidence.GetRequestJson()) <= maxOutputBytes {
				if f.MetadataJson != "" && json.Valid([]byte(f.MetadataJson)) {
					run.MetadataJson = f.MetadataJson
				}
				if f.SearchJson != "" && json.Valid([]byte(f.SearchJson)) {
					run.SearchJson = f.SearchJson
				}
				if len(f.FileIds) > 0 {
					run.FileIds = f.FileIds
				}
			}
			if complete {
				if !usageOnly(f) {
					run.ErrorClass, run.FinishReason = "after_finish", "error"
					return evidence
				}
				run.Usage = loop.MergeUsage(run.Usage, f.Usage)
				continue
			}
			if f.Complete && tail == nil {
				tail = time.NewTimer(modelTailTimeout)
				tailDeadline = tail.C
			}
			if rejection != nil || miss || f.Evidence.GetErrorClass() == "cache_miss" {
				if rejection == nil && !miss && cacheMissProof(candidate, f) {
					miss = true
					continue
				}
				if rejection == nil {
					run.ErrorClass = "cache_miss_conflict"
				}
				// Even a zero report after a rejection invalidates the retry.
				// Merge subsequent usage-only updates for this same attempt.
				if f.Usage != nil && proto.Size(f) <= maxOutputBytes && (f.Evidence == nil || f.Evidence.Digest == req.PlanDigest) {
					run.Usage = loop.MergeUsage(run.Usage, f.Usage)
					if rejection != nil && usageOnly(f) {
						continue
					}
				}
				return nil
			}
			if f.Evidence != nil {
				if f.Evidence.Digest != "" && f.Evidence.Digest != req.PlanDigest {
					run.ErrorClass = "evidence_mismatch"
					return nil
				}
				evidence = f.Evidence
			}
			if f.Usage != nil {
				run.Usage = loop.MergeUsage(run.Usage, f.Usage)
			}
			if proto.Size(f)-len(f.Evidence.GetRequestJson()) > maxOutputBytes || content.Len()+reasoning.Len()+len(f.TextDelta)+len(f.ReasoningDelta) > maxOutputBytes {
				run.ErrorClass = "output_limit"
				return evidence
			}
			at := time.Now()
			if f.ReasoningDelta != "" {
				t.speed.Observe(at, "reasoning", tokens.Write(f.ReasoningDelta))
			}
			if f.TextDelta != "" {
				t.speed.Observe(at, "text", tokens.Write(f.TextDelta))
			}
			for _, call := range f.ToolCalls {
				if call.Name != "" || call.ArgumentsJson != "" {
					tokens.Write(call.Name)
					t.speed.Observe(at, "tool", tokens.Write(call.ArgumentsJson))
				}
			}
			content.WriteString(f.TextDelta)
			if f.TextDelta != "" {
				draft.stage(t, run, content.String())
			}
			reasoning.WriteString(f.ReasoningDelta)
			if f.TextDelta != "" {
				t.view.text(j.Attempt, content.String())
				if time.Since(live.last) >= 24*time.Millisecond || content.Len()-live.sent >= maxChunkBytes {
					live.flush(ctx, content.String())
				}
			}
			if f.ErrorMessage != "" || f.Complete && f.FinishReason == "error" {
				run.ErrorClass, run.FinishReason = "provider_stream_unconfirmed", "error"
				if len(f.ToolCalls) > 0 || f.ReasoningSignature != "" {
					return nil
				}
				if evidence.GetDisposition() == "rejected" || evidence.GetDisposition() == "not_sent" {
					if !boundRejection(req, f) {
						return nil
					}
					rejection, evidence = f.Evidence, nil
					continue
				}
				run.ErrorClass = "provider_error"
				if !f.Complete {
					return evidence
				}
				complete = true
				continue
			}
			if f.Complete {
				complete = true
				if len(f.ToolCalls) > 0 && f.FinishReason != "tool_calls" && f.FinishReason != "function_call" && f.FinishReason != "stop" {
					run.ErrorClass, run.FinishReason = "truncated_tool_call", f.FinishReason
					return evidence
				}
				if len(f.ToolCalls) > 0 && !compiler.Supports(req.Plan.Route, "tools") {
					run.ErrorClass, run.FinishReason = "unsupported_tool_call", "error"
					return evidence
				}
				// Never register a proposal on a missing, unbound or ambiguous
				// final acknowledgement. This small proof is independent of
				// verbose diagnostics and remains mandatory with tracing off.
				if len(f.ToolCalls) > 0 && (f.Evidence.GetDisposition() != "sent" || f.Evidence.GetDigest() != req.PlanDigest || f.Evidence.GetErrorClass() != "") {
					run.ErrorClass, run.FinishReason = "unconfirmed_tool_call", "error"
					return evidence
				}
				// A contradictory trailer must not leave an executable tool
				// in the response, even if a transport error races the final frame.
				if len(f.ToolCalls) > 0 {
					pendingTool = f
					run.ErrorClass, run.FinishReason = "unconfirmed_tool_call", "error"
					continue
				}
				run.Response.Signature = f.ReasoningSignature
				run.FinishReason, run.ErrorClass = f.FinishReason, ""
				confirmed := f.Evidence.GetDisposition() == "sent" && f.Evidence.GetDigest() == req.PlanDigest && f.Evidence.GetErrorClass() == ""
				if content.Len() == 0 && len(run.FileIds) == 0 && !confirmed {
					run.ErrorClass = "empty"
				}
			}
		}
	}
}
