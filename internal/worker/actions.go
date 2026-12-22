package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

func (t *turn) definition(name string) *v1.ToolDefinition {
	for _, def := range t.input.Plan.Tools {
		if def.Name == name {
			return def
		}
	}
	return nil
}

func (t *turn) register(ctx context.Context, run *v1.RunRecord) error {
	j := t.j
	batch := &v1.RegisterRequest{TurnId: j.Turn, Epoch: j.Epoch, Versions: t.input.Plan.Versions, RegistrationId: "tools-" + run.AttemptId}
	seen := map[string]bool{}
	for i, call := range run.Response.ToolCalls {
		def := t.definition(call.Name)
		if def == nil || call.Id == "" || seen[call.Id] || !json.Valid([]byte(call.ArgumentsJson)) || len(call.ArgumentsJson) > 1<<20 {
			return invalid("invalid tool call")
		}
		seen[call.Id] = true
		key := fingerprint([]byte(fmt.Sprintf("%s/%s/%d", j.Turn, run.AttemptId, i)))
		deadline := run.FinishedAtMs + def.TimeoutMs
		if def.TimeoutMs <= 0 {
			deadline = run.FinishedAtMs + 120_000
		}
		if maxTime := t.input.Plan.Budget.DeadlineMs; maxTime > 0 {
			deadline = min(deadline, maxTime)
		}
		batch.Proposals = append(batch.Proposals, &v1.Proposal{ActionId: "act_" + key, OriginTurn: j.Turn, OwnerTurn: j.Turn, Call: call, ArgsDigest: sum([]byte(call.ArgumentsJson)), Target: def.Target, DispatchId: "dispatch_" + key, DefinitionVersion: def.Version, DeadlineMs: deadline, IterationNo: run.IterationNo, AttemptId: run.AttemptId})
	}
	response, err := t.actions.Register(ctx, request(batch, t.cfg.ServiceToken))
	if err != nil {
		return err
	}
	if len(response.Msg.Actions) != len(batch.Proposals) {
		return errors.New("host did not confirm the group")
	}
	for i, a := range response.Msg.Actions {
		p := batch.Proposals[i]
		if a.GetProposal().GetActionId() != p.ActionId || a.Proposal.DispatchId != p.DispatchId || a.Proposal.GetCall().GetId() != p.Call.Id || !bytes.Equal(p.ArgsDigest, a.Proposal.ArgsDigest) {
			return invalid("registered action mismatch")
		}
	}
	for _, a := range response.Msg.Actions {
		run.ActionIds = append(run.ActionIds, a.Proposal.ActionId)
		t.action(a)
		t.view.action(ctx, t.pub, j, a)
	}
	return t.checkpoint(running)
}

func (t *turn) actionsStep(ctx context.Context) error {
	j, d := t.j, t.state
	if n := len(d.Runs); n > 0 {
		run := d.Runs[n-1]
		if len(run.Response.GetToolCalls()) > 0 && len(run.ActionIds) == 0 {
			if err := t.register(ctx, run); err != nil {
				if definitive(connect.CodeOf(err)) {
					d.NextIntent = "invalid_tool"
					return nil
				}
				return err
			}
		}
	}
	var wait []string
	var until int64
	// Never append in completion order. Registration order is provider order.
	var inputs []*v1.ModelMessage
	var captured []*v1.Action
	for i := range t.input.Recovery.Actions {
		a := t.input.Recovery.Actions[i]
		p := a.GetProposal()
		if p.GetCall() == nil {
			return invalid("invalid action recovery")
		}
		if a.Status == "approved" && a.Executor != "browser" && p.DeadlineMs > time.Now().UnixMilli() {
			if err := t.invoke(ctx, a); err != nil {
				if !definitive(connect.CodeOf(err)) {
					return err
				}
				d.NextIntent = "action_rejected"
				return nil
			}
			if d.NextIntent == "stopped" {
				return nil
			}
			a = t.input.Recovery.Actions[i]
		}
		unsettled := a.Status == "pending" || a.Status == "approved" || a.Status == "claimed"
		if unsettled && (a.WaitInTurn || a.Status != "pending") {
			wait = append(wait, p.ActionId)
			if until == 0 || p.DeadlineMs < until {
				until = p.DeadlineMs
			}
			continue
		}
		id := fmt.Sprintf("%s/%d", p.ActionId, a.Version)
		if t.hasMessage(id) {
			continue
		}
		role, callID := "tool", p.Call.Id
		if p.OriginTurn != j.Turn || t.answered(p.Call.Id) {
			// A pending placeholder has already answered the provider call. Later
			// evidence is a new input; a second orphan tool_result would be invalid.
			role, callID = "user", ""
		}
		content := actionContent(a)
		if role == "user" {
			content = "Tool update for " + p.Call.Name + " (" + p.Call.Id + "): " + content
		}
		inputs = append(inputs, &v1.ModelMessage{Role: role, Id: id, ToolCallId: callID, Name: p.Call.Name, Content: content})
		captured = append(captured, a)
	}
	if len(wait) > 0 {
		return t.park(wait, until)
	}
	for i, a := range captured {
		t.traceTool(a, inputs[i])
	}
	d.Pending = append(inputs, d.Pending...)
	d.NextIntent = "model"
	if len(d.Pending) == 0 && len(d.Runs) > 0 {
		d.NextIntent = "finish"
	}
	return t.checkpoint(running)
}

func (t *turn) hasMessage(id string) bool {
	for _, r := range t.state.Runs {
		for _, m := range r.Inputs {
			if m.Id == id {
				return true
			}
		}
	}
	return slices.ContainsFunc(t.state.Pending, func(m *v1.ModelMessage) bool { return m.Id == id })
}

func (t *turn) answered(callID string) bool {
	for _, r := range t.state.Runs {
		for _, m := range r.Inputs {
			if m.ToolCallId == callID {
				return true
			}
		}
	}
	return false
}

func actionContent(a *v1.Action) string {
	if a.Receipt != nil && json.Valid([]byte(a.Receipt.ResultJson)) {
		return a.Receipt.ResultJson
	}
	status := a.Status
	if status == "pending" {
		status = "pending_approval"
	}
	raw, _ := json.Marshal(map[string]any{"status": status, "actionId": a.Proposal.ActionId, "executed": false})
	return string(raw)
}

func (t *turn) invoke(ctx context.Context, a *v1.Action) error {
	j, p := t.j, a.Proposal
	var info device.Info
	if a.Executor == "device" {
		client := device.Client{BaseURL: t.cfg.GatewayURL, ServiceToken: t.cfg.GatewayToken}
		target := device.Target{DeviceID: p.Target, UserID: j.User, WorkspaceID: j.Workspace}
		var err error
		info, err = client.Lookup(ctx, target)
		if err != nil {
			return err
		}
		if info.Target != target || !deviceRoute(t.input.Plan.Gateway, info.Authority, info.RouteVersion) {
			return invalid("device gateway route changed")
		}
	}
	claim, err := t.actions.Claim(ctx, request(&v1.ClaimRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, Version: a.Version, ClaimId: "claim-" + p.DispatchId, Executor: a.Executor, ArgsDigest: p.ArgsDigest, Target: p.Target}, t.cfg.ServiceToken))
	if err != nil {
		return err
	}
	c := claim.Msg
	if c.DispatchId != p.DispatchId || c.Grant == "" || c.Action.GetProposal().GetActionId() != p.ActionId {
		return invalid("invalid grant")
	}
	t.action(c.Action)
	t.view.action(ctx, t.pub, j, c.Action)
	// Persist a claimed action before any side effect. Following a crash the
	// owner must observe the host receipt or expiry, never invoke it again.
	if err = t.checkpoint(running); err != nil {
		return err
	}
	if c.AlreadyDispatched {
		return t.sync(ctx)
	}
	deadline := min(c.ExpiresAtMs, p.DeadlineMs)
	input := &v1.InvokeToolRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, DispatchId: p.DispatchId, Grant: c.Grant, Call: p.Call, Target: p.Target, DefinitionVersion: p.DefinitionVersion, DeadlineMs: deadline}
	child, cancel := context.WithDeadline(ctx, time.UnixMilli(deadline))
	defer cancel()
	result := make(chan *v1.Receipt, 1)
	updates := make(chan string, 1)
	if a.Executor == "device" {
		def := t.definition(p.Call.Name)
		if def == nil {
			return invalid("device definition expired")
		}
		go func() { result <- t.deviceCall(child, input, def, info) }()
	} else {
		go func() { result <- t.adapterCall(child, input, updates) }()
	}
	timer := time.NewTimer(t.nextRenewal())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			if err = t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
				return err
			}
			timer.Reset(t.nextRenewal())
		case <-child.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return t.sync(ctx)
		case <-t.signal:
			if t.store.target(j) > j.Seen {
				if err = t.sync(ctx); err != nil {
					return err
				}
				if t.state.NextIntent == "stopped" {
					return nil
				}
			}
		case message := <-updates:
			t.view.emit(ctx, t.pub, j, "action.progress", p.ActionId, j.ViewSeq+1, map[string]any{"actionId": p.ActionId, "message": message})
		case receipt := <-result:
			if receipt != nil {
				if receipt.ActionId != p.ActionId || receipt.DispatchId != p.DispatchId || !bytes.Equal(sum([]byte(receipt.ResultJson)), receipt.ResultDigest) {
					return invalid("unbound receipt")
				}
				_, err = t.actions.RecordReceipt(ctx, request(&v1.RecordReceiptRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, Grant: c.Grant, Receipt: receipt}, t.cfg.ServiceToken))
				if err != nil && !definitive(connect.CodeOf(err)) {
					return err
				}
			}
			// The host orders the receipt with stop, approval and steer. An
			// unacknowledged device result remains claimed until a callback or expiry.
			return t.sync(ctx)
		}
	}
}

func (t *turn) adapterCall(ctx context.Context, input *v1.InvokeToolRequest, updates chan<- string) *v1.Receipt {
	stream, err := t.adapter.InvokeTool(ctx, request(input, t.cfg.ServiceToken))
	if err != nil {
		return nil
	}
	defer stream.Close()
	var seq uint64
	for stream.Receive() {
		msg := stream.Msg()
		seq++
		if msg.Seq != seq || msg.DispatchId != input.DispatchId {
			return nil
		}
		if msg.Progress != "" {
			select {
			case updates <- msg.Progress:
			default:
			}
		}
		if msg.Complete {
			return msg.Receipt
		}
	}
	return nil
}

func (t *turn) deviceCall(ctx context.Context, input *v1.InvokeToolRequest, def *v1.ToolDefinition, info device.Info) *v1.Receipt {
	start := time.Now().UnixMilli()
	client := device.Client{BaseURL: t.cfg.GatewayURL, ServiceToken: t.cfg.GatewayToken}
	status, body := "failed", `{"success":false,"content":"Device offline","executed":false}`
	if info.Online {
		req := device.Request{Target: info.Target, Authority: info.Authority, RouteVersion: info.RouteVersion, SessionEpoch: info.SessionEpoch, CapabilitiesHash: info.CapabilitiesHash, OperationID: input.TurnId, ToolCallID: input.Call.Id, ActionID: input.ActionId, DispatchID: input.DispatchId, ToolName: def.ApiName, Identifier: def.Namespace, Arguments: json.RawMessage(input.Call.ArgumentsJson), DeadlineMS: input.DeadlineMs}
		res, err := client.Dispatch(ctx, req)
		if err != nil && ctx.Err() == nil {
			res, err = client.Probe(ctx, req)
		}
		if err != nil || res.Status == "pending" || res.Status == "unknown" {
			return nil
		}
		if json.Valid(res.Result) {
			body = string(res.Result)
			var payload struct {
				Success bool `json:"success"`
			}
			if json.Unmarshal(res.Result, &payload) == nil && payload.Success {
				status = "completed"
			}
		} else if res.Status == "cancelled" {
			status = "cancelled"
			body = `{"success":false,"content":"Cancelled"}`
		}
	}
	return &v1.Receipt{ActionId: input.ActionId, DispatchId: input.DispatchId, ReceiptId: "device-" + input.DispatchId, ResultJson: body, ResultDigest: sum([]byte(body)), Status: status, StartedAtMs: start, FinishedAtMs: time.Now().UnixMilli()}
}
