package worker

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

const (
	traceSchema = "loop.trace.v1"
	traceLimit  = 64 << 20
)

var (
	traceDue  = []byte("diagnostics.v1")
	traceLoss = []byte("incomplete.v1")
)

func (t *turn) traceModel(req *v1.StreamModelRequest, run *v1.RunRecord, e *v1.RequestEvidence) {
	if req.Plan.TracePolicy != "full" || t.input.Plan.TracePolicy != "full" {
		return
	}
	step := &v1.TraceStep{RunNo: run.RunNo, AttemptId: run.AttemptId, Type: "call_llm", StartMs: run.StartedAtMs, EndMs: run.FinishedAtMs}
	loop := map[string]any{"requestKey": run.RequestKey, "digest": run.Digest, "provider": run.Provider, "model": run.Model, "finishReason": run.FinishReason, "errorClass": run.ErrorClass, "route": req.Plan.Route.RouteRef}
	fields := map[string]any{"context": map[string]any{"phase": "call_llm", "payload": map[string]any{"model": run.Model, "provider": run.Provider}},
		"content": run.Response.Content, "reasoning": run.Response.Reasoning, "messagesDelta": []*v1.ModelMessage{run.Response}, "inputTokens": run.Usage.GetInputTokens(), "outputTokens": run.Usage.GetOutputTokens(),
		"totalCost": float64(run.Usage.GetCostMicros()) / 1e6, "totalTokens": run.Usage.GetTotalTokens(), "events": []any{map[string]any{"type": "stream_end", "finishReason": run.FinishReason}}}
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
	return map[string]any{"inputRefs": keys, "outputRef": list, "pool": pool, "metadata": json.RawMessage(t.attemptPanel)}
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
	if t.input.Plan.TracePolicy != "full" {
		return
	}
	p := a.Proposal
	start, end := a.Receipt.GetStartedAtMs(), a.Receipt.GetFinishedAtMs()
	if start <= 0 {
		start = time.Now().UnixMilli()
	}
	end = max(start, end)
	d := t.definition(p.Call.Name)
	step := &v1.TraceStep{RunNo: max(1, p.RunNo), Type: "call_tool", AttemptId: p.AttemptId, ActionId: p.ActionId, StartMs: start, EndMs: end, Dependencies: p.Call.DependsOn}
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
	loop["runNo"], loop["attemptId"], loop["actionId"], loop["schema"] = step.RunNo, step.AttemptId, step.ActionId, traceSchema
	fields["stepIndex"], fields["stepType"], fields["startedAt"], fields["completedAt"], fields["executionTimeMs"], fields["loop"] = step.Seq-1, step.Type, step.StartMs, step.EndMs, step.EndMs-step.StartMs, loop
	payload, err := json.Marshal(fields)
	if err != nil || len(payload) > 8<<20 {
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
	j.traceRecords = append(j.traceRecords, append([]byte{1}, raw...))
}

func (t *turn) finalize() error {
	j := t.j
	if t.input.Plan.TracePolicy == "full" {
		seal := &v1.TraceSeal{OperationId: j.Operation, TurnId: j.Turn, Epoch: j.Epoch, ExpectedSeq: j.TraceSeq, Status: j.Reason, Incomplete: j.TraceIncomplete || j.TraceSeq == 0}
		if seal.Incomplete {
			seal.Reason = "incomplete diagnostic capture"
		}
		raw, err := wire.Marshal(seal)
		if err != nil {
			return err
		}
		j.traceRecords = append(j.traceRecords, append([]byte{2}, raw...))
	}
	return t.store.update(j, 0)
}

// Diagnostics share the existing checkpoint transaction, but never await a
// remote upload. Independent bounded storage protects the execution journal.
func putDiagnostics(tx *bolt.Tx, j *job) error {
	q := tx.Bucket(traceDue)
	if j.TraceIncomplete {
		if err := tx.Bucket(traceLoss).Put([]byte(j.Operation), []byte{1}); err != nil {
			return err
		}
	}
	for _, raw := range j.traceRecords {
		if q.Sequence()+uint64(len(raw)) > traceLimit && raw[0] == 1 {
			j.TraceIncomplete = true
			if err := tx.Bucket(traceLoss).Put([]byte(j.Operation), []byte{1}); err != nil {
				return err
			}
			continue
		}
		key := binary.BigEndian.AppendUint64(nil, uint64(time.Now().UnixMilli()))
		key = append(key, raw[0])
		key = append(key, sum(raw)...)
		if q.Get(key) != nil {
			continue
		}
		if err := q.Put(key, raw); err != nil {
			return err
		}
		if err := q.SetSequence(q.Sequence() + uint64(len(raw))); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) shipDiagnostics(ctx context.Context) {
	defer s.wg.Done()
	idle := time.NewTicker(150 * time.Millisecond)
	defer idle.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		if s.shipOne(ctx) {
			continue
		}
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		case <-idle.C:
		}
	}
}

func (s *Service) shipOne(ctx context.Context) bool {
	var key, raw []byte
	var op string
	err := s.store.db.View(func(tx *bolt.Tx) error {
		k, v := tx.Bucket(traceDue).Cursor().First()
		if k == nil || binary.BigEndian.Uint64(k) > uint64(time.Now().UnixMilli()) {
			return nil
		}
		key, raw = bytes.Clone(k), bytes.Clone(v)
		return nil
	})
	if err != nil || len(raw) == 0 {
		return false
	}
	req, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if raw[0] == 1 {
		batch := &v1.TraceBatch{}
		if err = proto.Unmarshal(raw[1:], batch); err == nil {
			op = batch.OperationId
			_, err = s.traces.Append(req, request(batch, s.cfg.ServiceToken))
		}
	} else {
		seal := &v1.TraceSeal{}
		if err = proto.Unmarshal(raw[1:], seal); err == nil {
			op = seal.OperationId
			err = s.store.db.View(func(tx *bolt.Tx) error {
				if tx.Bucket(traceLoss).Get([]byte(op)) != nil {
					seal.Incomplete = true
					seal.Reason = "diagnostic gap"
				}
				return nil
			})
			if err == nil {
				_, err = s.traces.Seal(req, request(seal, s.cfg.ServiceToken))
			}
		}
	}
	retry := err != nil && !definitive(connect.CodeOf(err)) && !errors.Is(err, context.Canceled)
	err = s.store.db.Update(func(tx *bolt.Tx) error {
		q := tx.Bucket(traceDue)
		if err2 := q.Delete(key); err2 != nil {
			return err2
		}
		if retry || errors.Is(err, context.Canceled) {
			next := binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(time.Second*3).UnixMilli()))
			return q.Put(append(next, key[8:]...), raw)
		}
		if err != nil && raw[0] == 1 && op != "" {
			if err2 := tx.Bucket(traceLoss).Put([]byte(op), []byte{1}); err2 != nil {
				return err2
			}
		} else if raw[0] == 2 && op != "" {
			if err2 := tx.Bucket(traceLoss).Delete([]byte(op)); err2 != nil {
				return err2
			}
		}
		return q.SetSequence(q.Sequence() - uint64(len(raw)))
	})
	return err == nil
}
