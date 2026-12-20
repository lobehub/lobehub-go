package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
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
	items := make([]*v1.DevicePresence, len(q.DeviceIds))
	var wg sync.WaitGroup
	var once sync.Once
	var failed error
	fail := func(err error) { once.Do(func() { failed = err; cancel() }) }
	// Bound handshake concurrency even for a large enrolled workspace. An
	// incomplete response must not trigger automatic "sole device" routing.
	slots := make(chan struct{}, 8)
	for i, id := range q.DeviceIds {
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			target := device.Target{UserID: q.UserId, WorkspaceID: q.WorkspaceId, DeviceID: id}
			info, e := client.Lookup(ctx, target)
			if e != nil {
				fail(connect.NewError(connect.CodeUnavailable, errors.New("device lookup failed")))
				return
			}
			if info.Target != target || !deviceRoute(route, info.Authority, info.RouteVersion) || info.Online && info.SessionEpoch == 0 {
				fail(connect.NewError(connect.CodeFailedPrecondition, errors.New("device route changed")))
				return
			}
			if info.Online {
				items[i] = &v1.DevicePresence{DeviceId: id, CapabilitiesJson: publicDeviceCapabilities(info.Capabilities), Platform: publicDevicePlatform(info.Platform), SessionEpoch: info.SessionEpoch, Authority: info.Authority, RouteVersion: info.RouteVersion}
			}
		})
	}
	wg.Wait()
	if failed != nil {
		return nil, failed
	}
	if ctx.Err() != nil {
		return nil, connect.NewError(connect.CodeDeadlineExceeded, errors.New("device lookup timed out"))
	}
	for _, item := range items {
		if item != nil {
			response.Msg.Items = append(response.Msg.Items, item)
		}
	}
	return response, nil
}

func publicDevicePlatform(platform string) string {
	switch platform {
	case "darwin", "linux", "win32", "android", "ios", "windows", "macos":
		return platform
	}
	return ""
}

func publicDeviceCapabilities(raw json.RawMessage) string {
	var caps struct {
		MCP       bool `json:"loopMcpV1,omitempty"`
		Streaming *struct {
			Desktop   bool `json:"desktop"`
			Simulator bool `json:"simulator"`
		} `json:"streaming,omitempty"`
	}
	if len(raw) > 32<<10 || json.Unmarshal(raw, &caps) != nil {
		return "{}"
	}
	out, _ := json.Marshal(caps)
	return string(out)
}
