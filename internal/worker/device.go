package worker

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

// The journal retains only the identifiers required to look up an existing
// receipt. Service credentials and action grants never enter the checkpoint.
type deviceBinding struct {
	Gateway                 string
	Route, Session, Version uint64
	Started                 int64
}

const workspaceDeviceFeature = "workspace-device.v1"
const deviceSkillFeature = "skill.device.v1"
const deviceDirectoryFeature = "device-directory.v1"

// The host authorizes a named workspace machine. Its enrollment subject
// routes the device connection, never the turn, usage, views or model.
func (t *turn) permittedDeviceOwner(def *v1.ToolDefinition, owner string) bool {
	if def == nil || def.DeviceOwnerId != owner {
		return false
	}
	if owner == "" {
		return def.DeviceGrantRevision == ""
	}
	j := t.j
	return j.Workspace != "" && j.User != owner && j.Scope != "visitor" &&
		def.Executor == "device" && def.Namespace == "lobe-local-system" &&
		len(def.Scopes) == 2 && def.Scopes[0] == "builtin" && def.Scopes[1] == "builtin" &&
		def.DeviceGrantRevision != "" &&
		slices.Contains(t.input.GetPlan().GetFeatures(), workspaceDeviceFeature)
}

func (t *turn) deviceClient() device.Client {
	return device.Client{BaseURL: t.cfg.GatewayURL, ServiceToken: t.cfg.GatewayToken}
}

// lookupDevice repeats a lookup briefly, because a gateway restart is short. An
// error means that nothing was sent, so the caller can report the call as failed.
func (t *turn) lookupDevice(ctx context.Context, target device.Target) (info device.Info, err error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for pause := 250 * time.Millisecond; ; pause *= 2 {
		if info, err = t.deviceClient().Lookup(ctx, target); err == nil {
			return info, nil
		}
		select {
		case <-ctx.Done():
			return info, err
		case <-time.After(pause):
		}
	}
}

func (t *turn) deviceTarget(p *v1.Proposal) device.Target {
	subject := t.j.User
	if p.DeviceOwnerId != "" {
		subject = p.DeviceOwnerId
	}
	return device.Target{UserID: subject, WorkspaceID: t.j.Workspace, DeviceID: p.Target}
}
func (t *turn) boundRequest(p *v1.Proposal, f deviceBinding) device.Request {
	return device.Request{Target: t.deviceTarget(p), Authority: t.j.DeviceAuthority, RouteVersion: f.Route, SessionEpoch: f.Session, OperationID: t.j.Turn, ToolCallID: p.Call.Id, ActionID: p.ActionId, DispatchID: p.DispatchId}
}
func claimRequest(j *job, p *v1.Proposal, executor string, version uint64) *v1.ClaimRequest {
	return &v1.ClaimRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, Version: version, ClaimId: "claim-" + p.DispatchId, Executor: executor, ArgsDigest: p.ArgsDigest, Target: p.Target, DispatchId: p.DispatchId}
}

// The host replaces the content with an explanation for the model. It stores the
// code as the error of the call.
const offlineResult = `{"success":false,"content":"Device offline","error":{"code":"DEVICE_OFFLINE"},"executed":false}`

// The host accepts only this result from an external agent that never started.
const delegateOfflineResult = `{"success":false,"content":"Device offline","executed":false}`

// The device is connected, but the client on it cannot run the call.
const incapableResult = `{"success":false,"content":"This device cannot run the call.","error":{"code":"DEVICE_NO_CAPABLE_CLIENT"},"executed":false}`

func deviceReceipt(req device.Request, start int64, result device.Result) *v1.Receipt {
	status, body := "failed", offlineResult
	switch result.Status {
	case "offline":
		if req.ToolCallID == device.DelegatedCallID(req.OperationID) {
			body = delegateOfflineResult
		}
	case "cancelled":
		status, body = "cancelled", `{"success":false,"content":"Cancelled"}`
	case "completed", "failed":
		var payload struct {
			Success *bool `json:"success"`
		}
		if json.Unmarshal(result.Result, &payload) != nil || payload.Success == nil {
			return nil
		}
		if *payload.Success && result.Status == "completed" {
			status = "completed"
		}
		body = string(result.Result)
	default:
		return nil
	}
	return &v1.Receipt{ActionId: req.ActionID, DispatchId: req.DispatchID, ReceiptId: "device-" + req.DispatchID, ResultJson: body, ResultDigest: sum([]byte(body)), Status: status, StartedAtMs: start, FinishedAtMs: max(start, time.Now().UnixMilli())}
}

// The model's arguments remain the immutable approval subject. Only a
// successful claim supplies the private, directory-bound wire arguments.
// Never copy them to proposals, traces, view updates or the journal.
func boundDeviceArgs(def *v1.ToolDefinition, call *v1.ToolCall, grant *v1.ClaimResponse, directoryAware bool, capabilities json.RawMessage) (json.RawMessage, bool) {
	if def.Namespace == "builtin-skills" && def.ApiName == "execScript" && !isDeviceMCP(def) {
		if !directoryAware || def.Executor != "device" || !def.ApprovalRequired || def.DeviceOwnerId != "" || def.DeviceGrantRevision != "" ||
			!slices.Equal(def.Scopes, []string{"builtin", "builtin", deviceSkillFeature}) {
			return nil, false
		}
		args := json.RawMessage(grant.GetDeviceArgumentsJson())
		if !device.ValidSkillArguments("runCommand", args, capabilities) {
			return nil, false
		}
		return args, true
	}
	if def.Namespace != "lobe-local-system" || isDeviceMCP(def) {
		args := json.RawMessage(call.ArgumentsJson)
		if strings.TrimSpace(call.ArgumentsJson) == "" {
			args = json.RawMessage("{}")
		}
		return args, grant.DeviceArgumentsJson == nil
	}
	if !directoryAware || def.Executor != "device" || !slices.Equal(def.Scopes, []string{"builtin", "builtin"}) || grant.DeviceArgumentsJson == nil {
		return nil, false
	}
	args := json.RawMessage(grant.GetDeviceArgumentsJson())
	// Presence is advisory. A reconnect between projection and claim can
	// replace the device with a client lacking physical-path enforcement.
	if !device.ValidLocalArguments(def.ApiName, args, capabilities) {
		return nil, false
	}
	return args, true
}

func (t *turn) deviceCall(ctx context.Context, p *v1.Proposal, f deviceBinding, def *v1.ToolDefinition, info device.Info, deadline int64, claim *v1.ClaimResponse, directoryAware bool) *v1.Receipt {
	req := t.boundRequest(p, f)
	if !info.Online {
		return deviceReceipt(req, f.Started, device.Result{Status: "offline"})
	}
	client := t.deviceClient()
	req.CapabilitiesHash, req.ToolName, req.Identifier = info.CapabilitiesHash, def.ApiName, def.Namespace
	args, ok := boundDeviceArgs(def, p.Call, claim, directoryAware, info.Capabilities)
	if def.Namespace == "builtin-skills" && def.ApiName == "execScript" && !isDeviceMCP(def) {
		ok = ok && slices.Contains(t.input.GetPlan().GetFeatures(), deviceSkillFeature)
		req.Identifier, req.ToolName = "lobe-device-skill", "runCommand"
	}
	if !ok {
		return deviceReceipt(req, f.Started, device.Result{Status: "failed", Result: json.RawMessage(incapableResult)})
	}
	req.Arguments, req.DeadlineMS = args, deadline
	if isDeviceMCP(def) && !prepareDeviceMCP(&req, info, claim.Grant) {
		return deviceReceipt(req, f.Started, device.Result{Status: "failed", Result: json.RawMessage(incapableResult)})
	}
	result, err := client.Dispatch(ctx, req)
	query := t.boundRequest(p, f)
	if ctx.Err() != nil {
		cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 1500*time.Millisecond)
		defer cancel()
		_, _ = client.Cancel(cancelCtx, query)
		return nil
	}
	if err != nil {
		result, err = client.Probe(ctx, query)
		if err != nil || result.Status == "offline" {
			return nil
		}
	}
	return boundReceipt(req, p, f.Started, result)
}

// A local restart can have a completed gateway result and no host receipt.
// Re-read only the original claim and probe the recorded route/session. A
// stale epoch, changed ingress or missing evidence can never cause a resend.
func (t *turn) probeDevices(ctx context.Context) error {
	j := t.j
	for actionID, f := range t.devices {
		i, ok := t.actionIndex[actionID]
		if !ok {
			return invalid("unbound device action")
		}
		a := t.input.Recovery.Actions[i]
		if a.Status != "claimed" || a.Executor != "device" {
			delete(t.devices, actionID)
			continue
		}
		if f.Session == 0 || f.Gateway != fingerprint([]byte(t.cfg.GatewayURL)) {
			continue
		}
		p := a.Proposal
		reply, err := t.actions.Claim(ctx, request(claimRequest(j, p, a.Executor, f.Version), t.cfg.ServiceToken))
		if err != nil {
			if definitive(connect.CodeOf(err)) {
				continue
			}
			return err
		}
		c := reply.Msg
		if !c.AlreadyDispatched || c.Grant == "" || !proto.Equal(c.Action.GetProposal(), p) || c.DispatchId != p.DispatchId || c.Action.Status != "claimed" {
			continue
		}
		query := t.boundRequest(p, f)
		check, cancel := context.WithTimeout(ctx, 3*time.Second)
		res, err := t.deviceClient().Probe(check, query)
		cancel()
		if err != nil || res.Status == "offline" {
			continue
		}
		receipt := boundReceipt(query, p, f.Started, res)
		if receipt == nil {
			continue
		}
		if t.grants == nil {
			t.grants = map[string]string{}
		}
		t.grants[p.ActionId] = c.Grant
		if err = t.acceptReceipt(ctx, j.Turn, j.Generation, j.Epoch, c, receipt); err != nil {
			return err
		}
	}
	return t.sync(ctx)
}
