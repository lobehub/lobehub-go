package worker

import (
	"context"
	"encoding/json"
	"strings"
	"time"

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

func (t *turn) permittedDeviceOwner(def *v1.ToolDefinition, owner string) bool {
	return def != nil && owner == "" && def.DeviceOwnerId == "" && def.DeviceGrantRevision == ""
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

func (t *turn) deviceCall(ctx context.Context, input *v1.InvokeToolRequest, def *v1.ToolDefinition, info device.Info) *v1.Receipt {
	start := time.Now().UnixMilli()
	client := device.Client{BaseURL: t.cfg.GatewayURL, ServiceToken: t.cfg.GatewayToken}
	status, body := "failed", offlineResult
	if info.Online {
		args := json.RawMessage(input.Call.ArgumentsJson)
		if strings.TrimSpace(input.Call.ArgumentsJson) == "" {
			args = json.RawMessage("{}")
		}
		req := device.Request{Target: info.Target, Authority: info.Authority, RouteVersion: info.RouteVersion, SessionEpoch: info.SessionEpoch, CapabilitiesHash: info.CapabilitiesHash, OperationID: input.TurnId, ToolCallID: input.Call.Id, ActionID: input.ActionId, DispatchID: input.DispatchId, ToolName: def.ApiName, Identifier: def.Namespace, Arguments: args, DeadlineMS: input.DeadlineMs}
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
