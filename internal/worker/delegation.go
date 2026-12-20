package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

const delegatedFeature = "hetero.v1"

// The same check applies to immediate responses and read-only probes,
// including a response forwarded through a remote Device Gateway.
func boundReceipt(req device.Request, p *v1.Proposal, start int64, res device.Result) *v1.Receipt {
	if req.ToolCallID == device.DelegatedCallID(req.OperationID) && (res.Status == "completed" || res.Status == "failed") {
		parsed, ok := device.ParseDelegatedResult(res.Result)
		if !ok || parsed.Watch || parsed.SessionID != device.DelegatedSession([]byte(p.Call.ArgumentsJson)) {
			return nil
		}
	}
	return deviceReceipt(req, start, res)
}

// A CLI delegation is an already-authorized action, never a tool an LLM
// can select. Replacing either side of this boundary during Sync is unsafe.
func validateDelegation(turnID string, previous, plan *v1.Plan) error {
	call := plan.GetDelegatedCall()
	delegated := plan.GetRoute().GetProtocol() == "hetero"
	if previous != nil && (previous.DelegatedCall != nil) != delegated {
		return invalid("changed delegation mode")
	}
	if !delegated {
		if call != nil {
			return invalid("unexpected delegation")
		}
		for _, d := range plan.GetTools() {
			if d.GetNamespace() == device.DelegatedNamespace {
				return invalid("reserved CLI namespace")
			}
		}
		return nil
	}
	if call == nil || !slices.Contains(plan.Features, delegatedFeature) || len(plan.Tools) != 1 || len(plan.Alternatives) != 0 ||
		plan.GetBudget().GetDeadlineMs() <= 0 || call.Id != device.DelegatedCallID(turnID) || call.Name != device.DelegatedTool ||
		len(call.DependsOn) != 0 || call.Index != 0 || call.ParentId != "" || call.Signature != "" || device.DelegatedSession([]byte(call.ArgumentsJson)) == "" {
		return invalid("invalid CLI delegation")
	}
	d := plan.Tools[0]
	if d == nil || d.Name != call.Name || d.Namespace != device.DelegatedNamespace || d.ApiName != call.Name || d.Executor != "device" || d.Target == "" ||
		d.Version == 0 || d.ApprovalRequired || d.ReadOnly || d.TimeoutMs <= 0 || d.TimeoutMs > (24*time.Hour).Milliseconds() {
		return invalid("invalid delegated target")
	}
	if previous != nil && (len(previous.Tools) != 1 || !proto.Equal(previous.Tools[0], d) || !proto.Equal(previous.DelegatedCall, call) ||
		!proto.Equal(previous.Route, plan.Route) || previous.GetBudget().GetDeadlineMs() != plan.Budget.DeadlineMs) {
		return invalid("changed delegated target")
	}
	return nil
}

// Registration bytes must survive a lost reply. Derive all identities and
// the absolute deadline from the frozen plan, never from the current clock.
func delegatedProposal(turnID string, plan *v1.Plan) *v1.Proposal {
	c, d := plan.DelegatedCall, plan.Tools[0]
	key := fingerprint([]byte(turnID + "/" + c.Id + "/0"))
	return &v1.Proposal{ActionId: "act_" + key, DispatchId: "dispatch_" + key, OriginTurn: turnID, OwnerTurn: turnID, AttemptId: c.Id, RunNo: 1, Call: c, ArgsDigest: sum([]byte(c.ArgumentsJson)), Target: d.Target, DefinitionVersion: d.Version, DeadlineMs: plan.Budget.DeadlineMs}
}

func validDelegatedAction(a *v1.Action, p *v1.Proposal) bool {
	return a != nil && a.Executor == "device" && a.Version > 0 && proto.Equal(a.Proposal, p)
}

// Events and their per-session source cursor are persisted by the host
// before the CLI returns its receipt. No synthetic LLM run is stored. The
// CLI action can be parked and resumed with no live Worker connection.
func (t *turn) delegate(ctx context.Context) error {
	plan := t.input.Plan
	p := delegatedProposal(t.j.Turn, plan)
	actions := t.input.Recovery.Actions
	if len(actions) > 1 || len(t.state.Runs) != 0 || len(actions) > 0 && !validDelegatedAction(actions[0], p) {
		return invalid("unbound CLI recovery")
	}
	var a *v1.Action
	if len(actions) > 0 {
		a = actions[0]
	}
	if t.state.NextIntent == "stopped" || t.state.NextIntent == "deadline" {
		t.cancelBoundDevices(ctx)
		return t.finishDelegation(a, "interrupted", 0)
	}
	if t.state.NextIntent != "model" && t.state.NextIntent != "actions" {
		return t.finishDelegation(a, "error", 0)
	}
	t.state.NextIntent = "actions"
	if a == nil {
		q := &v1.RegisterRequest{TurnId: t.j.Turn, Epoch: t.j.Epoch, RegistrationId: p.AttemptId, Versions: plan.Versions, Proposals: []*v1.Proposal{p}}
		response, err := t.actions.Register(ctx, request(q, t.cfg.ServiceToken))
		if err != nil {
			if definitive(connect.CodeOf(err)) {
				return t.finishDelegation(nil, "error", 0)
			}
			return err
		}
		if len(response.Msg.Actions) != 1 || !validDelegatedAction(response.Msg.Actions[0], p) {
			return invalid("mismatched CLI registration")
		}
		t.action(response.Msg.Actions[0])
		return t.checkpoint(running)
	}
	switch a.Status {
	case "approved":
		err := t.invokeBatch(ctx, []*v1.Action{a})
		if err != nil && definitive(connect.CodeOf(err)) {
			return t.finishDelegation(a, "error", 0)
		}
		return err
	case "claimed":
		return t.park([]string{p.ActionId}, p.DeadlineMs)
	case "cancelled", "expired", "unknown":
		return t.finishDelegation(a, "interrupted", 0)
	case "completed", "failed":
		receipt := a.Receipt
		if receipt != nil && receipt.Status == a.Status && receipt.ActionId == p.ActionId && receipt.DispatchId == p.DispatchId && bytes.Equal(receipt.ResultDigest, sum([]byte(receipt.ResultJson))) {
			result, ok := device.ParseDelegatedResult([]byte(receipt.ResultJson))
			if ok && !result.Watch && result.Success == (a.Status == "completed") && result.SessionID == device.DelegatedSession([]byte(p.Call.ArgumentsJson)) {
				return t.finishDelegation(a, result.FinishReason, result.SourceSeq)
			}
		}
	}
	return t.finishDelegation(a, "error", 0)
}

func (t *turn) finishDelegation(a *v1.Action, reason string, sourceSeq uint64) error {
	j, plan := t.j, t.input.Plan
	call := plan.DelegatedCall
	if j.TraceSeq == 0 && plan.TracePolicy == "full" {
		start, end := a.GetReceipt().GetStartedAtMs(), a.GetReceipt().GetFinishedAtMs()
		if start <= 0 {
			start = time.Now().UnixMilli()
		}
		end = max(end, start)
		payload, _ := json.Marshal(map[string]any{"sourceSeq": sourceSeq, "finishReason": reason})
		step := &v1.TraceStep{Type: "call_tool", RunNo: 1, AttemptId: call.Id, ActionId: a.GetProposal().GetActionId(), StartMs: start, EndMs: end}
		result := map[string]any{"identifier": device.DelegatedNamespace, "apiName": device.DelegatedTool, "isSuccess": reason == "stop", "output": string(payload), "executionTimeMs": end - start}
		t.capture(step, map[string]any{"context": map[string]any{"phase": "call_tool"}, "toolsResult": []any{result}, "totalCost": 0, "totalTokens": 0}, map[string]any{"executor": "device", "status": a.GetStatus(), "sourceSeq": sourceSeq, "finishReason": reason})
	}
	// The host owns the already-persisted conversation. Never include the
	// session nonce, opaque CLI body, prompts or credentials in a Commit.
	result := &v1.ModelResult{AttemptId: call.Id, FinishReason: reason, TraceSeq: j.TraceSeq, CauseId: plan.CauseId}
	if reason == "error" {
		result.ErrorMessage = "External agent execution failed"
	}
	if err := t.checkpoint(running); err != nil {
		return err
	}
	return t.prepareCommit(j, result)
}
