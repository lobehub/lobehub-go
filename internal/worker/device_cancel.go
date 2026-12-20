package worker

import (
	"context"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Store only cancellation coordinates, in host action order. A recovered
// binding never enters the local claim/probe map and cannot start execution.
func (t *turn) retainDeviceBindings() {
	byAction := make(map[string]*v1.DeviceBinding)
	for _, b := range t.state.DeviceBindings {
		if b != nil {
			byAction[b.ActionId] = b
		}
	}
	for id, f := range t.devices {
		byAction[id] = &v1.DeviceBinding{ActionId: id, GatewayDigest: f.Gateway, RouteVersion: f.Route, SessionEpoch: f.Session}
	}
	t.state.DeviceBindings = nil
	for _, a := range t.input.GetRecovery().GetActions() {
		p := a.GetProposal()
		b := byAction[p.GetActionId()]
		if b == nil || b.SessionEpoch == 0 || len(b.GatewayDigest) != 64 || a.Executor != "device" || a.Status != "claimed" || p.GetOwnerTurn() != t.j.Turn || p.GetCall() == nil {
			continue
		}
		t.state.DeviceBindings = append(t.state.DeviceBindings, b)
	}
}

// Stop can arrive after Park on another generation. The gateway still
// verifies actor, workspace, operation, action, dispatch, route and session.
func (t *turn) cancelBoundDevices(ctx context.Context) {
	t.retainDeviceBindings()
	if len(t.state.DeviceBindings) == 0 {
		return
	}
	stop, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	gateway := fingerprint([]byte(t.cfg.GatewayURL))
	for _, b := range t.state.DeviceBindings {
		index, ok := t.actionIndex[b.ActionId]
		if !ok || b.GatewayDigest != gateway || stop.Err() != nil {
			continue
		}
		p := t.input.Recovery.Actions[index].Proposal
		req := t.boundRequest(p, deviceBinding{Route: b.RouteVersion, Session: b.SessionEpoch})
		_, _ = t.deviceClient().Cancel(stop, req)
	}
}
