package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

func (t *turn) history() []*v1.ModelMessage {
	messages := make([]*v1.ModelMessage, 0, len(t.input.Messages)+len(t.state.Runs)*2+len(t.state.Pending))
	messages = append(messages, t.input.Messages...)
	for _, run := range t.state.Runs {
		messages = append(messages, run.Inputs...)
		if response := t.response(run); response != nil {
			messages = append(messages, response)
		}
	}
	return append(messages, t.state.Pending...)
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

func (t *turn) contextPanel(ctx context.Context, req *v1.StreamModelRequest, run *v1.RunRecord, disposition string) {
	estimate := compiler.Estimate(req.Plan, req.SystemRole, req.Messages)
	panel := compiler.Panel(estimate, req.AttemptId, run.StartedAtMs, run.Usage, disposition)
	raw, _ := json.Marshal(panel)
	t.contextJSON = string(raw)
	t.view.mu.Lock()
	t.view.data.ContextJson = t.contextJSON
	t.view.mu.Unlock()
	t.view.emit(ctx, t.pub, t.j, "context.updated", req.AttemptId, t.j.ViewSeq+1, panel)
}

func (t *turn) model(ctx context.Context) error {
	j, d := t.j, t.state
	// A switch command may replace the plan while the stream is in flight.
	// Freeze this attempt's provider, policy and diagnostic evidence.
	plan := proto.CloneOf(t.input.Plan)
	route := plan.Route
	limit := t.limit()
	if limit != "" {
		plan.Tools = nil
	}
	compiler.FilterBuiltinTools(plan)
	if _, blocked := compiler.FilterMaterialRoute(plan); blocked {
		d.NextIntent = "required_material"
		return t.checkpoint(running)
	}
	system := t.input.SystemRole
	if len(t.input.Plan.Materials) != 0 {
		system = compiler.System(plan)
	}
	messages, changes, err := t.projection.Project(route, t.history())
	if err != nil {
		d.NextIntent = "invalid_context"
		if errors.Is(err, compiler.ErrRequiredMaterial) {
			d.NextIntent = "required_material"
		}
		return t.checkpoint(running)
	}
	if limit != "" {
		messages = ask(messages)
	}
	iterationNo := uint32(len(d.Runs) + 1)
	j.Attempt = fmt.Sprintf("attempt-%s-%d", j.ClaimID, iterationNo)
	req := &v1.StreamModelRequest{TurnId: j.Turn, Epoch: j.Epoch, AttemptId: j.Attempt, Provider: route.Provider, Model: route.Model, SystemRole: system, Messages: messages, IterationNo: iterationNo, Plan: plan, RequestKey: fmt.Sprintf("%s/%d", j.Turn, iterationNo)}
	raw, err := wire.Marshal(req)
	if err != nil {
		return err
	}
	req.PlanDigest = fingerprint(raw)
	now := time.Now().UnixMilli()
	run := &v1.RunRecord{IterationNo: iterationNo, Provider: route.Provider, Model: route.Model, StartedAtMs: now, AttemptId: j.Attempt, RequestKey: req.RequestKey, Digest: req.PlanDigest, Inputs: d.Pending, Response: &v1.ModelMessage{Role: "assistant", Id: j.Attempt, Provider: route.Provider, RouteRef: route.RouteRef}}
	run.ContextAccountingJson = t.accounting.JSON(req)
	run.Adopted = j.adopted(run.Inputs)
	j.AttemptDigest = req.RequestKey + "\n" + req.PlanDigest
	if err = t.checkpoint(dispatched); err != nil {
		return err
	}
	t.inflightInputs, d.Pending = run.Inputs, nil
	t.shown = plan.Tools
	t.view.text(j.Attempt, "")
	message := map[string]any{"id": j.Assistant, "role": "assistant", "parentId": j.Source, "createdAt": now}
	if j.Scope != "visitor" {
		message["model"], message["provider"] = req.Model, req.Provider
	}
	t.publishStart(ctx, &outbound{j.Attempt + "-start", event(j, "stream_start", map[string]any{"attemptId": j.Attempt, "assistantMessage": message}, now)})
	t.contextPanel(ctx, req, run, "prepared")
	evidence := t.streamAttempt(ctx, req, run)
	t.inflightInputs = nil
	if t.accessLost != nil {
		return t.accessLost
	}
	run.FinishedAtMs = max(now, time.Now().UnixMilli())
	if run.Usage != nil {
		used := run.Usage.GetTotalTokens()
		if run.Usage.TotalTokens == nil {
			used = run.Usage.GetInputTokens() + run.Usage.GetOutputTokens()
		}
		d.UsedTokens += used
	}
	disposition := evidence.GetDisposition()
	if disposition == "" {
		disposition = "unknown"
		if run.Response.Content != "" || len(run.Response.ToolCalls) > 0 || run.Usage != nil || len(run.FileIds) > 0 {
			disposition = "sent"
		}
	}
	t.contextPanel(ctx, req, run, disposition)
	d.Runs = append(d.Runs, run)
	if d.NextIntent != "stopped" {
		switch {
		case run.ErrorClass != "":
			d.NextIntent = "error"
		case len(run.Response.ToolCalls) > 0 || t.actionChange:
			d.NextIntent = "actions"
		case len(d.Pending) > 0:
			d.NextIntent = "model"
		default:
			d.NextIntent = "finish"
		}
	}
	t.traceModel(req, run, evidence, changes)
	if limit != "" {
		t.conclude(run, limit)
	}
	if err = t.finishAttempt(run); err != nil {
		return err
	}
	if err = t.checkpoint(running); err != nil {
		return err
	}
	if j.Scope != "visitor" {
		_ = t.pub.Publish(ctx, j.Attempt+"-end", event(j, "stream_end", map[string]any{"attemptId": j.Attempt, "messageId": j.Assistant, "finishReason": run.FinishReason}, run.FinishedAtMs))
	}
	return nil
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
	return out
}

func (t *turn) streamAttempt(parent context.Context, req *v1.StreamModelRequest, run *v1.RunRecord) *v1.RequestEvidence {
	// The time limit applies between steps. It never cuts an answer short.
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	j := t.j
	var content, reasoning strings.Builder
	var draft draftProgress
	var seq uint64
	var evidence *v1.RequestEvidence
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
				if miss {
					if ctx.Err() != nil || authorized != t.input.Plan {
						return nil
					}
					candidate, seq, miss = req, 0, false
					frames = t.streamFrames(ctx, req)
					continue
				}
				if complete && run.ErrorClass == "" {
					t.prefix, t.prefixDigest = req.Messages, req.PlanDigest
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
			if seq == 1 && f.Evidence.GetErrorClass() != "cache_miss" && !host.mark(ctx) {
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
			if miss || f.Evidence.GetErrorClass() == "cache_miss" {
				if miss || !cacheMissProof(candidate, f) {
					run.ErrorClass = "cache_miss_conflict"
					if f.Usage != nil && proto.Size(f) <= maxOutputBytes && (f.Evidence == nil || f.Evidence.Digest == req.PlanDigest) {
						run.Usage = f.Usage
					}
					return nil
				}
				miss = true
				continue
			}
			if f.Evidence != nil {
				if f.Evidence.Digest != "" && f.Evidence.Digest != req.PlanDigest {
					run.ErrorClass = "evidence_mismatch"
					return nil
				}
				evidence = f.Evidence
			}
			if f.Usage != nil {
				run.Usage = f.Usage
			}
			if complete && (f.Complete || f.TextDelta != "" || f.ReasoningDelta != "" || len(f.ToolCalls) > 0) {
				run.ErrorClass = "after_finish"
				return evidence
			}
			if proto.Size(f)-len(f.Evidence.GetRequestJson()) > maxOutputBytes || content.Len()+reasoning.Len()+len(f.TextDelta)+len(f.ReasoningDelta) > maxOutputBytes {
				run.ErrorClass = "output_limit"
				return evidence
			}
			content.WriteString(f.TextDelta)
			draft.stage(t, run, content.String())
			reasoning.WriteString(f.ReasoningDelta)
			if f.TextDelta != "" {
				t.view.text(j.Attempt, content.String())
				if time.Since(live.last) >= 24*time.Millisecond || content.Len()-live.sent >= maxChunkBytes {
					live.flush(ctx, content.String())
				}
			}
			if f.ErrorMessage != "" {
				run.ErrorClass, run.FinishReason = "provider_error", "error"
				return evidence
			}
			if f.Complete {
				complete = true
				if len(f.ToolCalls) > 0 && !compiler.Supports(req.Plan.Route, "tools") {
					run.ErrorClass, run.FinishReason = "unsupported_tool_call", "error"
					return evidence
				}
				run.Response.ToolCalls = f.ToolCalls
				run.Response.Signature = f.ReasoningSignature
				run.FinishReason, run.ErrorClass = f.FinishReason, ""
				confirmed := f.Evidence.GetDisposition() == "sent" && f.Evidence.GetDigest() == req.PlanDigest && f.Evidence.GetErrorClass() == ""
				if content.Len() == 0 && len(f.ToolCalls) == 0 && len(run.FileIds) == 0 && !confirmed {
					run.ErrorClass = "empty"
				}
			}
		}
	}
}
