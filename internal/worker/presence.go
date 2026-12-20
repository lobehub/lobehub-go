package worker

import (
	"context"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

// ListDevices resolves a bounded set of registry-authorized candidates only.
// It uses the same gateway, auth, scope and route fencing as Dispatch. No
// active-turn registration, persistent connection or device side effect.
func (s *Service) ListDevices(parent context.Context, req *connect.Request[v1.ListDevicesRequest]) (*connect.Response[v1.ListDevicesResponse], error) {
	if !s.ready.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("worker draining"))
	}
	q := req.Msg
	valid := func(id string) bool { return id != "" && len(id) <= 128 && !strings.ContainsAny(id, "\x00\r\t\n ") }
	invalid := connect.NewError(connect.CodeInvalidArgument, errors.New("invalid device candidates"))
	if !valid(q.UserId) || q.WorkspaceId != "" && !valid(q.WorkspaceId) || len(q.DeviceIds) > 64 {
		return nil, invalid
	}
	seen := map[string]bool{}
	for _, id := range q.DeviceIds {
		if !valid(id) || seen[id] {
			return nil, invalid
		}
		seen[id] = true
	}
	response := connect.NewResponse(&v1.ListDevicesResponse{})
	if len(q.DeviceIds) == 0 {
		return response, nil
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	route, err := s.gatewayRoute(ctx)
	if err != nil {
		return nil, err
	}
	if route.DeviceAuthority == "disabled" {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("device gateway disabled"))
	}
	client := device.Client{BaseURL: s.cfg.GatewayURL, ServiceToken: s.cfg.GatewayToken}
	items, err := client.LookupMany(ctx, q.UserId, q.WorkspaceId, q.DeviceIds)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("device lookup failed"))
	}
	for i, info := range items {
		if info.Target != (device.Target{UserID: q.UserId, WorkspaceID: q.WorkspaceId, DeviceID: q.DeviceIds[i]}) || !deviceRoute(route, info.Authority, info.RouteVersion) || info.Online && info.SessionEpoch == 0 {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("device route changed"))
		}
		if info.Online {
			response.Msg.Items = append(response.Msg.Items, &v1.DevicePresence{DeviceId: info.DeviceID, CapabilitiesJson: string(device.PublicCapabilities(info.Capabilities, info.Channel)), Platform: device.PublicPlatform(info.Platform), SessionEpoch: info.SessionEpoch, Authority: info.Authority, RouteVersion: info.RouteVersion})
		}
	}
	return response, nil
}
