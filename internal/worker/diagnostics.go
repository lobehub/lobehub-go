package worker

import (
	"encoding/json"

	"fmt"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/plan"
)

const (
	traceSchema = "loop.trace.v1"
	traceLimit  = 64 << 20
)

func (t *turn) traceModel(req *v1.StreamModelRequest, run *v1.RunRecord, e *v1.RequestEvidence, changes []plan.Change) {
	if t.j.TracePrefix == "" {
		return
	}
	step := &v1.TraceStep{IterationNo: run.IterationNo, AttemptId: run.AttemptId, Type: "call_llm", StartMs: run.StartedAtMs, EndMs: run.FinishedAtMs}
	loop := map[string]any{"requestKey": run.RequestKey, "digest": run.Digest, "provider": run.Provider, "model": run.Model, "finishReason": run.FinishReason, "errorClass": run.ErrorClass, "route": req.Plan.Route.RouteRef}
	fields := map[string]any{"context": map[string]any{"phase": "call_llm", "payload": map[string]any{"model": run.Model, "provider": run.Provider}},
		"content": run.Response.Content, "reasoning": run.Response.Reasoning, "messagesDelta": []*v1.ModelMessage{run.Response}, "inputTokens": run.Usage.GetInputTokens(), "outputTokens": run.Usage.GetOutputTokens(),
		"totalCost": float64(run.Usage.GetCostMicros()) / 1e6, "totalTokens": run.Usage.GetTotalTokens(), "events": []any{map[string]any{"type": "stream_end", "finishReason": run.FinishReason}}}
	if len(changes) > 0 {
		loop["transformations"] = changes
	}
	if t.j.TraceSeq == 0 {
		fields["messagesBaseline"] = req.Messages
		fields["toolsetBaseline"] = req.Plan.Tools
	}
	if e != nil {
		loop["upstreamId"], loop["protocol"], loop["disposition"], loop["dispatchedAt"], loop["encodedBytes"] = e.UpstreamId, e.Protocol, e.Disposition, e.DispatchedAtMs, e.EncodedBytes
		if json.Valid([]byte(e.MappingJson)) {
			loop["mapping"] = json.RawMessage(e.MappingJson)
		}
	}
	loop["usage"] = run.Usage
	var calls []map[string]any
	for _, call := range run.Response.ToolCalls {
		d := t.definition(call.Name)
		calls = append(calls, map[string]any{"id": call.Id, "identifier": d.GetNamespace(), "apiName": d.GetApiName(), "arguments": call.ArgumentsJson})
	}
	if len(calls) > 0 {
		fields["toolsCalling"] = calls
	}
	fields["contextEngine"] = t.contextEvidence(req, e)
	t.capture(step, fields, loop)
}

// Keep a shared prefix in the archive, never an entire history per step.
// The archive reader already understands these immutable list nodes.
func (t *turn) contextEvidence(req *v1.StreamModelRequest, e *v1.RequestEvidence) map[string]any {
	var payload map[string]json.RawMessage
	var messages []json.RawMessage
	if json.Unmarshal([]byte(e.GetRequestJson()), &payload) != nil || json.Unmarshal(payload["messages"], &messages) != nil {
		raw, _ := json.Marshal(req.Messages)
		_ = json.Unmarshal(raw, &messages)
		payload = map[string]json.RawMessage{}
	}
	delete(payload, "messages")
	pool := map[string]any{}
	keys := map[string]string{}
	for k, v := range payload {
		ref := "p-" + fingerprint(v)
		keys[k] = ref
		if !t.tracePool[ref] {
			pool[ref] = v
		}
	}
	refs := make([]string, 0, len(messages))
	for _, msg := range messages {
		ref := "m-" + fingerprint(msg)
		refs = append(refs, ref)
		if !t.tracePool[ref] {
			pool[ref] = msg
		}
	}
	if t.tracePool == nil {
		t.tracePool = map[string]bool{}
	}
	for ref := range pool {
		t.tracePool[ref] = true
	}
	list := fmt.Sprintf("list-%d", t.j.TraceSeq+1)
	node := map[string]any{"refs": refs}
	if len(t.traceRefs) > 0 && len(refs) >= len(t.traceRefs) && equalRefs(t.traceRefs, refs[:len(t.traceRefs)]) {
		node["base"], node["refs"] = t.traceList, refs[len(t.traceRefs):]
	}
	t.traceRefs, t.traceList = refs, list
	pool[list] = node
	return map[string]any{"inputRefs": keys, "outputRef": list, "pool": pool, "metadata": json.RawMessage(t.contextJSON)}
}

func equalRefs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (t *turn) traceTool(a *v1.Action, m *v1.ModelMessage) {
	if t.j.TracePrefix == "" {
		return
	}
	p := a.Proposal
	start, end := a.Receipt.GetStartedAtMs(), a.Receipt.GetFinishedAtMs()
	if start <= 0 {
		start = time.Now().UnixMilli()
	}
	end = max(start, end)
	d := t.definition(p.Call.Name)
	step := &v1.TraceStep{IterationNo: max(1, p.IterationNo), Type: "call_tool", AttemptId: p.AttemptId, ActionId: p.ActionId, StartMs: start, EndMs: end, Dependencies: p.Call.DependsOn}
	result := map[string]any{"identifier": d.GetNamespace(), "apiName": d.GetApiName(), "executionTimeMs": end - start, "output": m.Content, "isSuccess": a.Status == "completed"}
	if a.Executor == "device" {
		var metrics struct {
			Duration *int64 `json:"executionTimeMs"`
		}
		if json.Unmarshal([]byte(a.Receipt.GetResultJson()), &metrics) == nil && metrics.Duration != nil {
			result["deviceExecutionTimeMs"] = *metrics.Duration
		}
	}
	t.capture(step, map[string]any{"messagesDelta": []*v1.ModelMessage{m}, "toolsResult": []any{result}, "context": map[string]any{"phase": "call_tool"}, "totalCost": 0, "totalTokens": 0},
		map[string]any{"executor": a.Executor, "status": a.Status, "originTurn": p.OriginTurn, "ownerTurn": p.OwnerTurn, "receiptId": a.Receipt.GetReceiptId(), "version": a.Version})
}

func (t *turn) capture(step *v1.TraceStep, fields, loop map[string]any) {
	j := t.j
	j.TraceSeq++
	step.Seq = j.TraceSeq
	t.captureStepSources(step, fields)
	loop["iterationNo"], loop["attemptId"], loop["actionId"], loop["schema"] = step.IterationNo, step.AttemptId, step.ActionId, traceSchema
	fields["stepIndex"], fields["stepType"], fields["startedAt"], fields["completedAt"], fields["executionTimeMs"], fields["loop"] = step.Seq-1, step.Type, step.StartMs, step.EndMs, step.EndMs-step.StartMs, loop
	payload, err := json.Marshal(fields)
	if err != nil || len(payload) > 8<<20 || !traceSafe(payload) {
		j.TraceIncomplete = true
		return
	}
	step.Payload, step.Digest = payload, sum(payload)
	batch := &v1.TraceBatch{OperationId: j.Operation, TurnId: j.Turn, Epoch: j.Epoch, BatchId: fmt.Sprintf("%s-%d", j.ClaimID, j.TraceSeq), Schema: traceSchema, Steps: []*v1.TraceStep{step}}
	raw, err := wire.Marshal(batch)
	if err != nil {
		j.TraceIncomplete = true
		return
	}
	record := traceRecord{seq: step.Seq, data: append([]byte{1}, raw...)}
	if step.Type == "call_llm" {
		record.attempt = step.AttemptId
	}
	j.traceRecords = append(j.traceRecords, record)
}

func (j *job) traceSeal(status string, incomplete bool) ([]byte, error) {
	seal := &v1.TraceSeal{OperationId: j.Operation, TurnId: j.Turn, Epoch: j.Epoch, ExpectedSeq: j.TraceSeq, Status: status, Incomplete: incomplete || j.TraceIncomplete || j.TraceSeq == 0}
	if seal.Incomplete {
		seal.Reason = "incomplete diagnostic capture"
	}
	return wire.Marshal(seal)
}

func (t *turn) finalize() error {
	j := t.j
	if j.TracePrefix != "" {
		raw, err := j.traceSeal(j.Reason, false)
		if err != nil {
			return err
		}
		j.traceRecords = append(j.traceRecords, traceRecord{seq: j.TraceSeq, data: append([]byte{2}, raw...)})
	}
	return t.store.update(j, 0)
}
