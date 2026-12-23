package worker

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

const (
	traceSchema = "loop.trace.v1"
	traceLimit  = 64 << 20
)

// Match the model adapter's function projection. Never persist the execution
// contract here, since it includes target, membership and grant identifiers.
func traceToolset(defs []*v1.ToolDefinition) map[string]any {
	tools := make([]map[string]any, 0, len(defs))
	for _, d := range defs {
		if d == nil {
			continue
		}
		fn := map[string]any{"name": d.Name, "description": d.Description}
		if schema := json.RawMessage(d.SchemaJson); json.Valid(schema) {
			fn["parameters"] = schema
		}
		tools = append(tools, map[string]any{"type": "function", "function": fn})
	}
	return map[string]any{"tools": tools}
}

func (t *turn) traceModel(req *v1.StreamModelRequest, run *v1.RunRecord, e *v1.RequestEvidence) {
	if t.j.TracePrefix == "" || req.Plan.TracePolicy != "full" {
		return
	}
	defer t.elapsed(mCapture, time.Now())
	step := &v1.TraceStep{IterationNo: run.IterationNo, AttemptId: run.AttemptId, Type: "call_llm", StartMs: run.StartedAtMs, EndMs: run.FinishedAtMs}
	loop := map[string]any{"requestKey": run.RequestKey, "digest": run.Digest, "provider": run.Provider, "model": run.Model, "finishReason": run.FinishReason, "errorClass": run.ErrorClass, "route": req.Plan.Route.RouteRef}
	fields := map[string]any{"context": map[string]any{"phase": "call_llm", "payload": map[string]any{"model": run.Model, "provider": run.Provider}},
		"content": run.Response.Content, "reasoning": run.Response.Reasoning, "messagesDelta": []*v1.ModelMessage{run.Response}}
	// The v1 archive validator and StepSnapshot require numeric totals.
	// Only sparse loop.usage and llm_result indicate reported fields.
	fields["totalCost"], fields["totalTokens"] = 0, 0
	traceUsage(fields, run)
	if t.usage.prediction != nil && (e.GetDisposition() == "sent" || run.Usage != nil || run.Response.GetContent() != "" || run.Response.GetReasoning() != "" || len(run.Response.GetToolCalls()) > 0) {
		loop["calibration"] = t.usage.prediction
	}
	if t.j.TraceSeq == 0 {
		fields["messagesBaseline"] = req.Messages
		fields["toolsetBaseline"] = traceToolset(req.Plan.Tools)
	}
	if e != nil {
		loop["upstreamId"], loop["protocol"], loop["disposition"], loop["encodedBytes"] = e.UpstreamId, e.Protocol, e.Disposition, e.EncodedBytes
		if e.DispatchedAtMs > 0 {
			loop["dispatchedAt"] = e.DispatchedAtMs
		}
		if json.Valid([]byte(e.MappingJson)) {
			loop["mapping"] = json.RawMessage(e.MappingJson)
		}
	}
	loop["usage"] = run.Usage
	loop["speed"] = t.speed.Panel(run.ErrorClass != "")
	if out := t.compiled; out != nil {
		loop["inputDigest"], loop["rawInput"], loop["estimatedInput"], loop["reused"] = out.Digest, out.Raw, out.Estimate.Input, out.Reused
		if len(out.Changes) > 0 {
			loop["transformations"] = out.Changes
		}
		if len(out.Covered) > 0 {
			loop["summarized"] = out.Covered
		}
	}
	var calls []map[string]any
	for _, call := range run.Response.ToolCalls {
		d := t.definition(call.Name)
		calls = append(calls, map[string]any{"id": call.Id, "identifier": d.GetNamespace(), "apiName": d.GetApiName(), "arguments": call.ArgumentsJson})
	}
	if len(calls) > 0 {
		fields["toolsCalling"] = calls
	}
	if projection, ok := t.contextEvidence(req, e); ok {
		fields["contextEngine"] = projection
		loop["inputSource"] = "adapter"
		if e.GetRequestJson() == "" {
			loop["inputSource"] = "compiled"
		}
	} else {
		loop["inputSource"] = "missing"
		t.j.TraceIncomplete = true
	}
	t.capture(step, fields, loop)
	if d := t.state; d != nil {
		d.EvidenceBase, d.EvidenceSeq = nil, 0
		cursor := e.GetProjectionCursor()
		if !t.j.TraceIncomplete && validProjection(cursor) &&
			cursor.RequestDigest == t.traceDigest && int(cursor.Count) == t.traceCount {
			d.EvidenceBase, d.EvidenceSeq = cursor, t.j.TraceSeq
		}
	}
	if t.j.TraceIncomplete {
		t.traceDigest, t.traceList, t.traceCount, t.tracePool = "", "", 0, nil
	}
}

func validProjection(c *v1.ProjectionCursor) bool {
	if c.GetCount() == 0 || c.RequestDigest == "" || len(c.RequestDigest) > 256 || len(c.ProjectionDigest) != 64 {
		return false
	}
	_, err := hex.DecodeString(c.ProjectionDigest)
	return err == nil
}

// A tool step can follow the last model list. Preserve its own sequence
// rather than attaching a new list to the last tool's trace number.
func (t *turn) restoreProjection() {
	d := t.state
	t.traceList, t.traceDigest, t.traceCount, t.tracePool = "", "", 0, nil
	if t.j.TracePrefix == "" || t.j.TraceIncomplete ||
		d.EvidenceSeq == 0 || d.EvidenceSeq > t.j.TraceSeq || !validProjection(d.EvidenceBase) {
		d.EvidenceBase, d.EvidenceSeq = nil, 0
		return
	}
	t.traceList = fmt.Sprintf("list-%d", d.EvidenceSeq)
	t.traceDigest, t.traceCount = d.EvidenceBase.RequestDigest, int(d.EvidenceBase.Count)
}

// A received suffix references a specific successful adapter projection,
// including the preceding system message. Only the latest list ID, count and
// digest are needed to extend it. The adapter verifies a restored prefix
// against the current request without consulting historical diagnostics.
func (t *turn) contextEvidence(req *v1.StreamModelRequest, e *v1.RequestEvidence) (map[string]any, bool) {
	var payload map[string]json.RawMessage
	var messages []json.RawMessage
	base, count := e.GetMessageBaseDigest(), int(e.GetRetainedMessages())
	if base != "" || count != 0 {
		if base == "" || count == 0 || base != t.traceDigest || count != t.traceCount || t.traceList == "" ||
			e.GetDigest() != req.PlanDigest || e.GetRequestJson() == "" {
			return nil, false
		}
	}
	if raw := e.GetRequestJson(); raw != "" {
		if len(raw) > 8<<20 || json.Unmarshal([]byte(raw), &payload) != nil ||
			json.Unmarshal(payload["messages"], &messages) != nil || messages == nil {
			return nil, false
		}
		delete(payload, "messages")
		if base != "" {
			want := len(req.Messages)
			if req.SystemRole != "" {
				want++
			}
			if count+len(messages) != want {
				return nil, false
			}
		}
	} else {
		// This is the input compiled before dispatch. Do not label it as the
		// provider request if the adapter did not supply one.
		raw, err := json.Marshal(req.Messages)
		if err != nil || json.Unmarshal(raw, &messages) != nil {
			return nil, false
		}
	}
	pool := map[string]any{}
	keys := map[string]string{}
	// The list already references earlier messages. This bounded dictionary
	// only avoids re-emitting values, such as unchanged parameters, on resets.
	if t.tracePool == nil {
		t.tracePool = map[string]bool{}
	}
	intern := func(prefix string, v json.RawMessage) string {
		key := prefix + fingerprint(v)
		if !t.tracePool[key] {
			pool[key] = v
			if len(t.tracePool) >= 2048 {
				clear(t.tracePool)
			}
			t.tracePool[key] = true
		}
		return key
	}
	for k, v := range payload {
		keys[k] = intern("p-", v)
	}
	refs := make([]string, 0, len(messages))
	for _, m := range messages {
		refs = append(refs, intern("m-", m))
	}
	list := fmt.Sprintf("list-%d", t.j.TraceSeq+1)
	node := map[string]any{"refs": refs}
	if base != "" {
		node["base"] = t.traceList
	}
	pool[list] = node
	t.traceList, t.traceCount, t.traceDigest = list, count+len(messages), ""
	if e.GetRequestJson() != "" && e.GetDigest() == req.PlanDigest {
		t.traceDigest = req.PlanDigest
	}
	ce := map[string]any{"inputRefs": keys, "outputRef": list, "pool": pool}
	if json.Valid([]byte(t.attemptPanel)) {
		ce["metadata"] = json.RawMessage(t.attemptPanel)
	}
	return ce, true
}

func (t *turn) traceTool(a *v1.Action, m *v1.ModelMessage) {
	if t.j.TracePrefix == "" {
		return
	}
	defer t.elapsed(mCapture, time.Now())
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
	t.metrics.capturedBytes.Add(uint64(len(raw) + 1))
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
