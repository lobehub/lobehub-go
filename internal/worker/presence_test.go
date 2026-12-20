package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/device"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

func TestListDevicesOnlyChecksBoundTargets(t *testing.T) {
	const token = "synthetic-device-gateway-service-token"
	var probes atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "no", 401)
			return
		}
		probes.Add(1)
		if r.URL.Path == "/internal/v1/route" {
			_ = json.NewEncoder(w).Encode(gateway.Route{Engine: "go-v1", Mode: "hybrid", AgentAuthority: "go", AgentRouteVersion: 1, DeviceAuthority: "edge", DeviceRouteVersion: 4})
			return
		}
		if r.URL.Path != "/internal/v1/device" {
			http.NotFound(w, r)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		var body struct {
			Type    string
			Request device.Request
		}
		if wsjson.Read(r.Context(), ws, &body) != nil || body.Type != "lookup_many" || body.Request.UserID != "u" || body.Request.WorkspaceID != "w" {
			return
		}
		var items []device.Info
		for _, id := range body.Request.CandidateIDs {
			target := body.Request.Target
			target.DeviceID = id
			i := device.Info{Target: target, Online: id != "offline", Authority: "edge", RouteVersion: 4, SessionEpoch: 47, Platform: "linux", Channel: "cli", Capabilities: json.RawMessage(`{"loopMcpV1":true,"loopPtyV1":"desktop","token":"omitted","paths":["omitted"]}`)}
			switch id {
			case "wrong":
				i.UserID = "other"
			case "stale":
				i.RouteVersion = 3
			case "empty":
				i.SessionEpoch = 0
			}
			items = append(items, i)
		}
		_ = wsjson.Write(r.Context(), ws, map[string]any{"items": items})
	}))
	defer upstream.Close()
	pool := newRPCPools(3)
	s := &Service{pools: pool, cfg: Config{GatewayURL: upstream.URL, GatewayToken: token, ServiceToken: "synthetic-device-worker-service-token"}}
	s.ready.Store(true)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	c := rpc.NewViewServiceClient(host.Client(), host.URL)
	call := func(ids ...string) (*v1.ListDevicesResponse, error) {
		res, err := c.ListDevices(t.Context(), request(&v1.ListDevicesRequest{UserId: "u", WorkspaceId: "w", DeviceIds: ids}, s.cfg.ServiceToken))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	if _, err := c.ListDevices(t.Context(), request(&v1.ListDevicesRequest{UserId: "u", DeviceIds: []string{"active"}}, "anonymous")); err == nil {
		t.Fatal("missing authorization")
	}
	if res, err := call(); err != nil || len(res.Items) != 0 {
		t.Fatal("empty lookup must not enumerate")
	}
	for _, ids := range [][]string{{"active", "active"}, {" "}, {strings.Repeat("x", 129)}, make([]string, 65)} {
		if _, err := call(ids...); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal("invalid page", err)
		}
	}
	if probes.Load() != 0 {
		t.Fatal("invalid candidates reached the gateway")
	}
	res, err := call("offline", "active")
	if err != nil || len(res.Items) != 1 {
		t.Fatal(res, err)
	}
	if probes.Load() != 2 {
		t.Fatal("expected one route query and one WS for the complete page")
	}
	i := res.Items[0]
	if i.DeviceId != "active" || i.CapabilitiesJson != `{"loopMcpV1":true,"loopPtyV1":"cli"}` || i.SessionEpoch != 47 || i.Platform != "linux" || i.Authority != "edge" || i.RouteVersion != 4 {
		t.Fatal(i)
	}
	for _, id := range []string{"wrong", "stale", "empty"} {
		if res, err := call("active", id); err == nil || res != nil {
			t.Fatal("must not trust partial presence", id)
		}
	}
}
