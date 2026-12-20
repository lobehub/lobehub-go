package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

func TestGatewayProbeFiltersDisabledCapabilities(t *testing.T) {
	_, cfg, _ := fixture(t)
	s, _ := start(t, cfg)
	reply, err := s.Capabilities(t.Context(), connect.NewRequest(&v1.CapabilitiesRequest{Protocol: protocol, Required: []string{"device.v1", "turn.v1", "hetero.v1"}}))
	if err != nil {
		t.Fatal(err)
	}
	r := reply.Msg.Gateway
	if !slices.Contains(reply.Msg.Supported, "code.v1") || r.GetEngine() != "go-v1" || r.Mode != "standalone" || r.AgentAuthority != "go" || r.AgentRouteVersion != 1 || r.DeviceAuthority != "disabled" || r.DeviceRouteVersion != 0 || !slices.Equal(reply.Msg.Missing, []string{"device.v1", "hetero.v1"}) {
		t.Fatal(reply.Msg)
	}
}

func TestGatewayProbeDoesNotAcceptLegacyOrBypass(t *testing.T) {
	const token = "synthetic-gateway-service-test-token"
	var redirected atomic.Bool
	good := gateway.Route{Engine: "go-v1", Mode: "hybrid", AgentAuthority: "edge", DeviceAuthority: "go", AgentRouteVersion: 7, DeviceRouteVersion: 3}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			redirected.Store(true)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token || r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/internal/v1/route") {
			w.WriteHeader(401)
			return
		}
		route := good
		switch strings.TrimSuffix(r.URL.Path, "/internal/v1/route") {
		case "/old":
			w.WriteHeader(404)
			return
		case "/missing":
			_, _ = w.Write([]byte(`{"engine":"go-v1","mode":"standalone","agentAuthority":"go","agentRouteVersion":1,"deviceAuthority":"disabled"}`))
			return
		case "/redirect":
			http.Redirect(w, r, "/other", 302)
			return
		case "/unavailable":
			w.WriteHeader(503)
			return
		case "/blocked":
			<-r.Context().Done()
			return
		case "/malformed":
			_, _ = w.Write([]byte("{}"))
			return
		case "/large":
			_, _ = w.Write([]byte(strings.Repeat(" ", 4097)))
			return
		case "/do":
			route.Mode = "do"
		case "/legacy":
			route.Engine = "legacy"
		case "/disabled":
			route.DeviceAuthority = "disabled"
		case "/mixed":
			route.Mode = "standalone"
		case "/zero":
			route.AgentRouteVersion = 0
		case "/unsafe":
			route.AgentRouteVersion = 1 << 53
		case "/unknown":
			route.AgentAuthority = "foreign"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(route)
	}))
	defer server.Close()
	s := &Service{cfg: Config{GatewayToken: token}, pools: newRPCPools(1)}
	defer s.pools.closeIdle()
	for _, path := range []string{"old", "missing", "redirect", "forbidden", "malformed", "large", "do", "legacy", "disabled", "mixed", "zero", "unsafe", "unknown", "unavailable", "blocked", "valid"} {
		t.Run(path, func(t *testing.T) {
			s.cfg.GatewayURL = server.URL + "/" + path
			s.cfg.GatewayToken = token
			if path == "forbidden" {
				s.cfg.GatewayToken = "invalid"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			route, err := s.gatewayRoute(ctx)
			if path == "valid" {
				if err != nil || route.GetAgentRouteVersion() != 7 || route.GetDeviceRouteVersion() != 3 || route.GetMode() != "hybrid" {
					t.Fatal(route, err)
				}
				return
			}
			expected := connect.CodeFailedPrecondition
			if path == "blocked" || path == "unavailable" {
				expected = connect.CodeUnavailable
			}
			if route != nil || connect.CodeOf(err) != expected || redirected.Load() {
				t.Fatal(route, err)
			}
		})
	}
	server.Close()
	if route, err := s.gatewayRoute(t.Context()); route != nil || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(route, err)
	}
}

func TestFrozenGatewayBinding(t *testing.T) {
	r := &v1.GatewayRoute{Engine: "go-v1", Mode: "hybrid", AgentAuthority: "go", DeviceAuthority: "edge", AgentRouteVersion: 8, DeviceRouteVersion: 3}
	j := job{RouteVersion: 8}
	if j.bindGateway(nil) == nil || j.bindGateway(r) != nil || j.AgentAuthority != "go" || j.bindGateway(nil) == nil {
		t.Fatal("version was not pinned")
	}
	r.AgentAuthority = "edge"
	if j.bindGateway(r) == nil {
		t.Fatal("writer changed")
	}
	r.AgentAuthority = "go"
	if !deviceRoute(r, "edge", 3) || deviceRoute(r, "edge", 2) || deviceRoute(r, "go", 3) || deviceRoute(nil, "edge", 2) {
		t.Fatal("misrouted device")
	}
	j = job{RouteVersion: 1}
	if j.bindGateway(nil) != nil || j.bindGateway(r) == nil {
		t.Fatal("legacy route mismatch")
	}
}
