package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func (t *turn) history() []*v1.ModelMessage {
	messages := make([]*v1.ModelMessage, 0, len(t.input.Messages)+len(t.state.Runs)*2+len(t.state.Pending))
	messages = append(messages, t.input.Messages...)
	for _, run := range t.state.Runs {
		messages = append(messages, run.Inputs...)
		if run.Response != nil {
			messages = append(messages, run.Response)
		}
	}
	return append(messages, t.state.Pending...)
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

func (t *turn) compile(in compiler.Input) (*compiler.Compiled, error) {
	defer t.elapsed(mCompile, time.Now())
	pins := map[string]bool{}
	var pending uint32
	for _, a := range t.input.Recovery.Actions {
		switch a.Status {
		case "pending", "approved", "claimed":
			pins[a.Proposal.AttemptId] = true
			pending++
		}
	}
	// Fill a local copy at dispatch so no history or grants survive Sync.
	in.Plan, in.System, in.History, in.Anchor = t.input.Plan, t.input.SystemRole, t.history(), t.j.Source
	in.Actions, in.Pinned = t.input.Recovery.Actions, pins
	in.PrivateFrom, in.Prefix, in.OmitSampler = t.privateFrom, t.prefix, t.omitSampler
	out, err := t.engine.Compile(in)
	if err == nil {
		t.privateFrom = out.PrivateFrom
		out.Estimate.PendingActions = pending
	}
	return out, err
}

func modelAttemptID(claimID string, seq uint64) string {
	return fmt.Sprintf("attempt-%s-%d", claimID, seq)
}

// An iteration can have several model attempts only when the adapter
// positively rules out an accepted invocation. Every dispatch is fenced
// before I/O and appears separately in the diagnostic log and cost ledger.
func (t *turn) model(ctx context.Context) error {
	j, d := t.j, t.state
	// Retry ceilings apply across the entire iteration. Fallbacks and provider
	// limits are valid only on the plan that rejected the request.
	var policy loop.Policy
	var retry compiler.Input
	iterationNo := uint32(len(d.Runs) + 1)
	t.actionChange = false
	for {
		authorized := t.input.Plan
		out, err := t.compile(retry)
		if err != nil {
			switch {
			case errors.Is(err, compiler.ErrBudget):
				d.NextIntent = "context_budget"
				var blocked *compiler.BudgetError
				if errors.As(err, &blocked) {
					t.blockContext(out, blocked, policy.Repairs)
				}
			case errors.Is(err, compiler.ErrRequiredMaterial):
				d.NextIntent = "required_material"
			default:
				d.NextIntent = "invalid_context"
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
		t.view.text(j.Attempt, "")
		run.StartedAtMs = time.Now().UnixMilli()
		if j.Scope != "visitor" {
			_ = t.pub.Publish(ctx, j.Attempt+"-start", event(j, "stream_start", map[string]any{"attemptId": j.Attempt, "assistantMessage": map[string]any{"id": j.Assistant, "role": "assistant", "parentId": j.Source, "model": req.Model, "provider": req.Provider, "createdAt": run.StartedAtMs}}, run.StartedAtMs))
		}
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
		if run.ErrorClass == "provider_error" && evidence.GetErrorClass() != "" {
			run.ErrorClass = evidence.ErrorClass
		}
		if disposition == "sent" {
			t.usage.record(req, run, evidence, out.Estimate, t.speed.EstimatedOutput(), &t.metrics.usage)
		}
		var blocked map[string]any
		if disposition == "rejected" && run.ErrorClass == "context_length_exceeded" {
			retry.Reported = reportedLimit(evidence, route)
			if !decision.Retry && d.NextIntent != "stopped" {
				blocked = map[string]any{"source": "provider", "repairs": policy.Repairs}
				if bound, ok := retry.Reported.InputBound(route); ok {
					blocked["input"], blocked["limit"] = retry.Reported.Input, bound
				}
			}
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
		if field := decision.OmitSampler; field != "" {
			if _, ok := compiler.WithoutSampler(route.OptionsJson, field); !ok || replaced || t.omitSampler != "" {
				decision.Retry = false
			} else {
				// Keep this downgrade only for the current authorized plan. The
				// plan and its approval versions remain immutable.
				t.omitSampler = field
				t.privateFrom = len(t.history()) + len(run.Inputs)
				t.prefix, t.prefixDigest = nil, ""
				t.usage = turnUsage{}
			}
		}
		if j.Scope != "visitor" {
			_ = t.pub.Publish(ctx, j.Attempt+"-end", event(j, "stream_end", map[string]any{"attemptId": j.Attempt, "messageId": j.Assistant, "finishReason": run.FinishReason}, run.FinishedAtMs))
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
			// Durable response first. The next boundary can now adopt an
			// input, register the group or atomically seal this exact result.
			return t.checkpoint(running)
		}
		// Keep the original inputs ahead of steers accepted while streaming.
		t.metrics.modelRetries.Add(1)
		// Recovery at this fence is conservative: never synthesize a replay.
		d.Pending = append(run.Inputs, d.Pending...)
		if err = t.checkpoint(dispatched); err != nil {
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
		case "context_length_exceeded":
			// A later transport retry must not repeat the previous shrink.
			retry.Previous, retry.Repair = out.Estimate.Input, policy.Repairs
		case "unsupported_feature":
			retry.Portable = true
		case "unsupported_tool_delta":
			retry.FullTools = true
		}
	}
}

func (t *turn) recheck(ctx context.Context, delay time.Duration) error {
	end := time.Now().Add(delay)
	for {
		if deadline := t.input.Plan.Budget.DeadlineMs; deadline > 0 && end.UnixMilli() >= deadline {
			t.state.NextIntent = "deadline"
			return nil
		}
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
		if reason := loop.Limit(t.input.Plan.Budget, t.state, time.Now().UnixMilli()); reason != "" {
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
	out.Messages, out.Plan = req.Messages[n:], req.Plan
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
	ctx, cancel := context.WithCancel(parent)
	if limit := req.Plan.Budget.DeadlineMs; limit > 0 {
		cancel()
		ctx, cancel = context.WithDeadline(parent, time.UnixMilli(limit))
	}
	defer cancel()
	j := t.j
	var content, reasoning strings.Builder
	var draft draftProgress
	var tokens compiler.TextCounter
	var seq, chunk uint64
	var evidence, rejection *v1.RequestEvidence
	var pendingTool *v1.StreamModelResponse
	var tail *time.Timer
	var tailDeadline <-chan time.Time
	defer func() {
		if tail != nil {
			tail.Stop()
		}
	}()
	timer := time.NewTimer(t.nextRenewal())
	defer timer.Stop()
	last := time.Time{}
	sent := 0
	connected := j.Scope != "visitor"
	flush := func() {
		for connected && t.accessLost == nil && sent < content.Len() {
			end := min(content.Len(), sent+maxChunkBytes)
			for end < content.Len() && !utf8.RuneStart(content.String()[end]) {
				end--
			}
			chunk++
			msg := event(j, "stream_chunk", map[string]any{"attemptId": j.Attempt, "textOffset": sent, "chunkType": "text", "content": content.String()[sent:end], "messageId": j.Assistant}, time.Now().UnixMilli())
			if t.pub.Publish(ctx, fmt.Sprintf("%s-%d", j.Attempt, chunk), msg) != nil {
				connected = false
			}
			sent = end
			last = time.Now()
		}
	}
	defer func() {
		flush()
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
		case <-t.signal:
			if t.store.target(j) > j.Seen {
				if err := t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
					return evidence
				}
				if err := t.startApproved(parent); err != nil && !errors.Is(err, errInboxAhead) {
					return evidence
				}
			}
		case <-timer.C:
			if err := t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
				return evidence
			}
			timer.Reset(t.nextRenewal())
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
				if !complete && !errors.Is(frame.err, context.Canceled) {
					run.ErrorClass = "transport"
				}
				return evidence
			}
			if f.AttemptId != req.AttemptId || f.Seq != seq+1 {
				run.ErrorClass = "sequence"
				return evidence
			}
			seq = f.Seq
			if seq == 1 && f.Evidence.GetErrorClass() != "cache_miss" && t.store != nil && t.store.db != nil && j.token != "" {
				if _, err := t.store.execute(ctx, j.Turn, "first", j.token, j.Epoch, j.Attempt, j.AttemptDigest); err != nil {
					return evidence
				}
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
				if time.Since(last) >= 24*time.Millisecond || content.Len()-sent >= maxChunkBytes {
					flush()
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
				if content.Len() == 0 && len(run.FileIds) == 0 {
					run.ErrorClass = "empty"
				}
			}
		}
	}
}
