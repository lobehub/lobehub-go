package worker

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/device"
)

type grantHost struct {
	rpc.ActionServiceClient
	action *v1.Action
}

func (h *grantHost) Claim(_ context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	a := proto.CloneOf(h.action)
	a.Status, a.Version = "claimed", r.Msg.Version+1
	return connect.NewResponse(&v1.ClaimResponse{DispatchId: r.Msg.DispatchId, Action: a, Grant: "grant", ExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}), nil
}

// Without a reachable gateway the call ends with a result the model can act on.
// Rescheduling the whole turn would repeat for as long as the outage lasts.
func TestUnreachableDeviceGatewayFailsTheCall(t *testing.T) {
	tr := localJournal(t)
	gateway := httptest.NewServer(nil)
	tr.cfg.GatewayURL, tr.cfg.GatewayToken = gateway.URL, strings.Repeat("g", 32)
	gateway.Close()
	p := &v1.Proposal{ActionId: "a", OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn, DispatchId: "d", AttemptId: "m", IterationNo: 1, Target: "laptop", DefinitionVersion: 1, Call: &v1.ToolCall{Id: "c", Name: "run", ArgumentsJson: "{}"}, DeadlineMs: time.Now().Add(time.Hour).UnixMilli()}
	a := &v1.Action{Proposal: p, Executor: "device", Status: "approved", Version: 1}
	tr.input.Plan.Tools = []*v1.ToolDefinition{{Name: "run", Executor: "device", Target: "laptop", Version: 1, TimeoutMs: 60_000}}
	tr.actions = &grantHost{action: a}
	tr.view = tr.newView(tr.j)
	tr.action(a)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if err := tr.launch(t.Context(), []*v1.Action{a}); err != nil {
		t.Fatal("an unreachable gateway stopped the turn:", err)
	}
	defer tr.stopTools()
	select {
	case err := <-tr.early.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no result")
	}
	page, err := tr.store.inspect(t.Context(), &v1.InspectRequest{TurnId: tr.j.Turn, Limit: 8})
	if err != nil || len(page.Commands) != 2 {
		t.Fatal("the result is not in the inbox", err)
	}
	r := page.Commands[1].Action.GetReceipt()
	if r.GetStatus() != "failed" || r.DispatchId != "d" || !strings.Contains(r.ResultJson, `"executed":false`) || !strings.Contains(r.ResultJson, "gateway") || !strings.Contains(r.ResultJson, `"code":"DEVICE_GATEWAY_UNREACHABLE"`) {
		t.Fatal("unclear result", r)
	}
}

// The host turns this code into the text and the stored error of the previous
// engine.
func TestOfflineDeviceIsNamed(t *testing.T) {
	tr := localJournal(t)
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", Call: &v1.ToolCall{Id: "c", ArgumentsJson: "{}"}}
	started := time.Now()
	r := tr.deviceCall(t.Context(), p, deviceBinding{}, &v1.ToolDefinition{Name: "run"}, device.Info{}, 0, nil, false)
	if r.GetStatus() != "failed" || r.ResultJson != `{"success":false,"content":"Device offline","error":{"code":"DEVICE_OFFLINE"},"executed":false}` {
		t.Fatal("unclear result", r)
	}
	if time.Since(started) > time.Second {
		t.Fatal("waited for an offline device")
	}
}

// The host accepts only this exact result from an external agent that never
// started. It reports the failure of the whole turn itself.
func TestUndeliveredDelegationKeepsItsResult(t *testing.T) {
	tr := localJournal(t)
	call := &v1.ToolCall{Id: device.DelegatedCallID(tr.j.Turn), Name: device.DelegatedTool, ArgumentsJson: delegateArgs}
	tr.input.Plan.DelegatedCall = call
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", Call: call}
	for name, r := range map[string]*v1.Receipt{
		"offline":     tr.deviceCall(t.Context(), p, deviceBinding{}, &v1.ToolDefinition{Name: call.Name}, device.Info{}, 0, nil, false),
		"unreachable": tr.gatewayFailure(p, deviceBinding{}, &v1.InvokeToolRequest{ActionId: "a", DispatchId: "d"}),
	} {
		if r.GetStatus() != "failed" || r.ResultJson != `{"success":false,"content":"Device offline","executed":false}` {
			t.Error(name, "would be refused by the host", r)
		}
	}
}

func TestDeviceThatCannotRunTheCallIsNamed(t *testing.T) {
	tr := localJournal(t)
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", Call: &v1.ToolCall{Id: "c", ArgumentsJson: "{}"}}
	claim := &v1.ClaimResponse{Grant: "grant"}
	info := device.Info{Online: true, Capabilities: json.RawMessage(`{}`)}
	for name, def := range map[string]*v1.ToolDefinition{
		"directory": {Name: "read", ApiName: "readFile", Namespace: "lobe-local-system", Executor: "device", Scopes: []string{"builtin", "builtin"}},
		"mcp":       {Name: "show", ApiName: "show", Namespace: "local", Executor: "device", Scopes: []string{"mcp", "mcp", "mcp.device.v1"}},
	} {
		r := tr.deviceCall(t.Context(), p, deviceBinding{}, def, info, time.Now().Add(time.Minute).UnixMilli(), claim, true)
		if r.GetStatus() != "failed" || !strings.Contains(r.ResultJson, `"error":{"code":"DEVICE_NO_CAPABLE_CLIENT"}`) || !strings.Contains(r.ResultJson, `"executed":false`) {
			t.Error(name, "unclear result", r)
		}
	}
}
