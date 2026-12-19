package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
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

func (t *turn) contextPanel(ctx context.Context, req *v1.StreamModelRequest, usage *v1.TokenUsage) {
	plan := req.Plan
	count := func(s string) int {
		n := 0
		for _, r := range s {
			if r > 127 {
				n += 4
			} else {
				n++
			}
		}
		return (n + 3) / 4
	}
	section := func(id, label string, n int) map[string]any {
		return map[string]any{"id": id, "label": label, "tokens": n, "estimated": true}
	}
	system, tools, history, results := count(req.SystemRole), 0, 0, 0
	for _, tool := range plan.Tools {
		tools += count(tool.Name) + count(tool.Description) + count(tool.SchemaJson)
	}
	for _, m := range req.Messages {
		n := count(m.Content) + count(m.Reasoning) + 4
		for _, c := range m.ToolCalls {
			n += count(c.Name) + count(c.ArgumentsJson)
		}
		for _, part := range m.Parts {
			if part.Tokens != nil {
				n += int(part.GetTokens())
			} else {
				n += count(part.Text)
			}
		}
		if m.Role == "tool" {
			results += n
		} else {
			history += n
		}
	}
	total := system + tools + history + results
	measured := usage != nil && usage.InputTokens != nil
	if measured {
		total = int(usage.GetInputTokens())
	}
	panel := map[string]any{"estimated": !measured, "model": req.Model, "provider": req.Provider, "window": plan.Route.ContextWindow, "reserved": plan.Route.ReservedOutput,
		"input": total, "remaining": int64(plan.Route.ContextWindow) - int64(plan.Route.ReservedOutput) - int64(total), "sections": []any{section("system", "Instructions", system), section("tools", "Tools", tools), section("history", "Messages", history), section("results", "Tool results", results)}}
	if usage != nil {
		panel["usage"] = map[string]any{"inputTokens": usage.InputTokens, "outputTokens": usage.OutputTokens, "reasoningTokens": usage.ReasoningTokens, "cacheRead": usage.CacheRead, "cacheWrite": usage.CacheWrite, "totalTokens": usage.TotalTokens, "source": usage.Source}
	}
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
	no := uint32(len(d.Runs) + 1)
	j.Attempt = fmt.Sprintf("attempt-%s-%d", j.ClaimID, no)
	req := &v1.StreamModelRequest{TurnId: j.Turn, Epoch: j.Epoch, AttemptId: j.Attempt, Provider: route.Provider, Model: route.Model, SystemRole: t.input.SystemRole, Messages: t.history(), RunNo: no, Plan: plan, RequestKey: fmt.Sprintf("%s/%d", j.Turn, no)}
	raw, err := wire.Marshal(req)
	if err != nil {
		return err
	}
	req.PlanDigest = fingerprint(raw)
	now := time.Now().UnixMilli()
	run := &v1.RunRecord{RunNo: no, Provider: route.Provider, Model: route.Model, StartedAtMs: now, AttemptId: j.Attempt, RequestKey: req.RequestKey, Digest: req.PlanDigest, Inputs: d.Pending, Response: &v1.ModelMessage{Role: "assistant", Id: j.Attempt, Provider: route.Provider, RouteRef: route.RouteRef}}
	if err = t.checkpoint(dispatched); err != nil {
		return err
	}
	d.Pending = nil
	t.view.text(j.Attempt, "")
	if j.Scope != "visitor" {
		_ = t.pub.Publish(ctx, j.Attempt+"-start", event(j, "stream_start", map[string]any{"attemptId": j.Attempt, "assistantMessage": map[string]any{"id": j.Assistant, "role": "assistant", "parentId": j.Source, "model": req.Model, "provider": req.Provider, "createdAt": now}}, now))
	}
	t.contextPanel(ctx, req, nil)
	evidence := t.streamAttempt(ctx, req, run)
	run.FinishedAtMs = max(now, time.Now().UnixMilli())
	if run.Usage != nil {
		used := run.Usage.GetTotalTokens()
		if run.Usage.TotalTokens == nil {
			used = run.Usage.GetInputTokens() + run.Usage.GetOutputTokens()
		}
		d.UsedTokens += used
		t.contextPanel(ctx, req, run.Usage)
	}
	d.Runs = append(d.Runs, run)
	if d.NextIntent != "stopped" {
		switch {
		case run.ErrorClass != "":
			d.NextIntent = "error"
		case len(run.Response.ToolCalls) > 0:
			d.NextIntent = "actions"
		case len(d.Pending) > 0:
			d.NextIntent = "model"
		default:
			d.NextIntent = "finish"
		}
	}
	t.traceModel(req, run, evidence)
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
	out.RunNo, out.RequestKey, out.PlanDigest = req.RunNo, req.RequestKey, req.PlanDigest
	out.Messages, out.Plan = req.Messages[n:], req.Plan
	out.BaseDigest, out.RetainPrefix = t.prefixDigest, uint32(n)
	return out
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
	var seq, chunk uint64
	var evidence *v1.RequestEvidence
	timer := time.NewTimer(t.nextRenewal())
	defer timer.Stop()
	last := time.Time{}
	sent := 0
	connected := j.Scope != "visitor"
	flush := func() {
		for connected && sent < content.Len() {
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
	frames := t.streamFrames(ctx, candidate)
	complete := false
	run.FinishReason, run.ErrorClass = "interrupted", "incomplete"
	for {
		select {
		case <-ctx.Done():
			return evidence
		case <-t.signal:
			if t.store.target(j) > j.Seen {
				if err := t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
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
			if candidate != req && seq == 1 && f.Complete && f.Evidence.GetDisposition() == "not_sent" && f.Evidence.GetErrorClass() == "cache_miss" {
				candidate, seq = req, 0
				frames = t.streamFrames(ctx, req)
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
			reasoning.WriteString(f.ReasoningDelta)
			if f.TextDelta != "" {
				t.view.text(j.Attempt, content.String())
				if time.Since(last) >= 24*time.Millisecond || content.Len()-sent >= maxChunkBytes {
					flush()
				}
			}
			if f.ErrorMessage != "" {
				run.ErrorClass, run.FinishReason = "provider_error", "error"
				return evidence
			}
			if f.Complete {
				complete = true
				run.Response.ToolCalls = f.ToolCalls
				run.Response.Signature = f.ReasoningSignature
				run.FinishReason, run.ErrorClass = f.FinishReason, ""
				if content.Len() == 0 && len(f.ToolCalls) == 0 {
					run.ErrorClass = "empty"
				}
			}
		}
	}
}
