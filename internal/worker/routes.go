package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

// The host negotiates through the Worker. Do not use the public browser or
// device address to decide where a Worker is allowed to execute a turn.
func (s *Service) gatewayRoute(parent context.Context) (*v1.GatewayRoute, error) {
	ctx, cancel := context.WithTimeout(parent, 1500*time.Millisecond)
	defer cancel()
	unavailable := connect.NewError(connect.CodeUnavailable, errors.New("Go gateway unavailable"))
	incompatible := connect.NewError(connect.CodeFailedPrecondition, errors.New("incompatible Go gateway"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(s.cfg.GatewayURL, "/")+"/internal/v1/route", nil)
	if err != nil {
		return nil, incompatible
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.GatewayToken)
	req.Header.Set("Accept", "application/json")
	reply, err := s.pools.control.Do(req)
	if err != nil {
		return nil, unavailable
	}
	defer reply.Body.Close()
	if reply.StatusCode >= 500 || reply.StatusCode == 429 {
		return nil, unavailable
	}
	if reply.StatusCode != http.StatusOK {
		return nil, incompatible
	}
	data, err := io.ReadAll(io.LimitReader(reply.Body, 4097))
	if err != nil {
		return nil, unavailable
	}
	// A disabled device route has an explicit version zero. Omitting the
	// field, or returning null, is an incomplete gateway descriptor.
	var r struct {
		gateway.Route
		Version *uint64 `json:"deviceRouteVersion"`
	}
	if len(data) > 4096 || json.Unmarshal(data, &r) != nil || r.Version == nil {
		return nil, incompatible
	}
	route := &v1.GatewayRoute{Engine: r.Engine, Mode: r.Mode, AgentAuthority: r.AgentAuthority, AgentRouteVersion: r.AgentRouteVersion, DeviceAuthority: r.DeviceAuthority, DeviceRouteVersion: *r.Version}
	if !validGatewayRoute(route) {
		return nil, incompatible
	}
	return route, nil
}

func validGatewayRoute(r *v1.GatewayRoute) bool {
	if r == nil || r.Engine != "go-v1" || r.AgentRouteVersion == 0 || r.AgentRouteVersion > 1<<53-1 || r.DeviceRouteVersion > 1<<53-1 {
		return false
	}
	if r.AgentAuthority != "go" && r.AgentAuthority != "edge" {
		return false
	}
	if r.DeviceAuthority != "go" && r.DeviceAuthority != "edge" && r.DeviceAuthority != "disabled" {
		return false
	}
	if (r.DeviceAuthority == "disabled") != (r.DeviceRouteVersion == 0) {
		return false
	}
	hybrid := r.AgentAuthority == "edge" || r.DeviceAuthority == "edge"
	return hybrid && r.Mode == "hybrid" || !hybrid && r.Mode == "standalone"
}

func (j *job) bindGateway(r *v1.GatewayRoute) error {
	if r == nil {
		if j.RouteVersion > 1 || j.AgentAuthority != "" {
			return invalid("gateway route missing")
		}
		return nil
	}
	if !validGatewayRoute(r) || r.AgentRouteVersion != max(1, j.RouteVersion) || (j.AgentAuthority != "" && j.AgentAuthority != r.AgentAuthority) {
		return invalid("gateway route changed")
	}
	j.AgentAuthority = r.AgentAuthority
	j.DeviceAuthority = r.DeviceAuthority
	return nil
}

func deviceRoute(r *v1.GatewayRoute, authority string, version uint64) bool {
	if r == nil {
		return version <= 1
	}
	return validGatewayRoute(r) && r.DeviceAuthority != "disabled" && r.DeviceAuthority == authority && r.DeviceRouteVersion == version
}
