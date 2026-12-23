package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/device"
	"github.com/lobehub/lobehub-go/internal/gateway"
	"github.com/lobehub/lobehub-go/internal/testredis"
)

const delegateArgs = `{"sessionId":"private-session","agentType":"test-agent","prompt":"private-prompt","cwd":"/scoped"}`
const delegateDone = `{"content":"","success":true,"executionTimeMs":604,"state":{"sessionId":"private-session","finishReason":"stop","sourceSeq":77}}`

func delegationPlan() *v1.Plan {
	return &v1.Plan{
		Features: []string{"turn.v1", "sync.v1", "park.v1", "trace.v1", "device.v1", "actions.v1", delegatedFeature},
		CauseId:  "origin", TracePolicy: "full", Generation: 1, Versions: &v1.Versions{Route: 1},
		Budget:        &v1.Budget{DeadlineMs: time.Now().Add(time.Hour).UnixMilli()},
		Route:         &v1.Route{Protocol: "hetero", Model: "external", Provider: "cli"},
		Tools:         []*v1.ToolDefinition{{Namespace: device.DelegatedNamespace, ApiName: device.DelegatedTool, Name: device.DelegatedTool, Executor: "device", Target: "laptop", Version: 7, TimeoutMs: 3600_000, WaitInTurn: true}},
		DelegatedCall: &v1.ToolCall{Id: device.DelegatedCallID("op1"), Name: device.DelegatedTool, ArgumentsJson: delegateArgs},
	}
}

func TestDelegatedPlanRejectsUntrustedVariants(t *testing.T) {
	good := delegationPlan()
	if validateDelegation("op1", nil, good) != nil {
		t.Fatal("rejected a host-frozen call")
	}
	for name, change := range map[string]func(*v1.Plan){
		"extra tool":     func(p *v1.Plan) { p.Tools = append(p.Tools, &v1.ToolDefinition{}) },
		"different call": func(p *v1.Plan) { p.DelegatedCall.Id = "forged" },
		"unnegotiated":   func(p *v1.Plan) { p.Features = nil },
		"implicit model": func(p *v1.Plan) { p.Route.Protocol = "openai" },
		"model tool":     func(p *v1.Plan) { p.Route.Protocol = "openai"; p.DelegatedCall = nil },
		"missing tool":   func(p *v1.Plan) { p.Tools = nil },
		"arbitrary executable": func(p *v1.Plan) {
			p.DelegatedCall.ArgumentsJson = `{"sessionId":"s","agentType":"a","prompt":"p","command":"/bin/sh"}`
		},
		"credential": func(p *v1.Plan) {
			p.DelegatedCall.ArgumentsJson = `{"sessionId":"s","agentType":"a","prompt":"p","apiKey":"private"}`
		},
		"wrong executor": func(p *v1.Plan) { p.Tools[0].Executor = "adapter" },
		"duplicate": func(p *v1.Plan) {
			p.DelegatedCall.ArgumentsJson = `{"sessionId":"s","sessionId":"t","agentType":"a","prompt":"p"}`
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := proto.CloneOf(good)
			change(p)
			if validateDelegation("op1", nil, p) == nil {
				t.Fatal("accepted a different call")
			}
		})
	}
	replacement := proto.CloneOf(good)
	replacement.Tools[0].Target = "other"
	if validateDelegation("op1", good, replacement) == nil {
		t.Fatal("retargeted a frozen CLI call")
	}
	if validateDelegation("op1", good, &v1.Plan{}) == nil {
		t.Fatal("delegation changed to model")
	}
}

type cliHost struct {
	*planHost
	registrations int
}

func (h *cliHost) Register(_ context.Context, r *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.registrations++
	if len(r.Msg.Proposals) != 1 || !proto.Equal(delegatedProposal("op1", h.plan), r.Msg.Proposals[0]) {
		h.t.Error("unbound CLI proposal")
	}
	if h.action != nil && !proto.Equal(h.action.Proposal, r.Msg.Proposals[0]) {
		h.t.Error("changed registration after uncertainty")
	}
	h.action = &v1.Action{Executor: "device", Proposal: r.Msg.Proposals[0], Status: "approved", Version: 1, WaitInTurn: true}
	if h.scenario == "registration" && h.registrations == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost registration response"))
	}
	return connect.NewResponse(&v1.RegisterResponse{Actions: []*v1.Action{proto.CloneOf(h.action)}}), nil
}

// A worker that resumes a wait asks again, to read a result it may have missed.
func (h *cliHost) Claim(ctx context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	h.mu.Lock()
	if h.scenario == "deadline" && h.action.Status == "claimed" {
		defer h.mu.Unlock()
		return connect.NewResponse(&v1.ClaimResponse{Action: proto.CloneOf(h.action), DispatchId: h.action.Proposal.DispatchId, AlreadyDispatched: true}), nil
	}
	h.mu.Unlock()
	return h.planHost.Claim(ctx, r)
}

func (h *cliHost) RecordReceipt(_ context.Context, r *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	receipt := r.Msg.Receipt
	if receipt.ActionId != h.action.Proposal.ActionId || receipt.DispatchId != h.action.Proposal.DispatchId {
		h.t.Error("unbound CLI receipt")
	}
	if h.action.Receipt != nil {
		return connect.NewResponse(&v1.RecordReceiptResponse{Version: h.action.Version, Duplicate: true}), nil
	}
	h.action.Receipt = receipt
	h.action.Status = receipt.Status
	h.action.Version++
	h.commands = append(h.commands, &v1.Command{Kind: "receipt", CommandId: "done", Seq: 2, Action: proto.CloneOf(h.action)})
	return connect.NewResponse(&v1.RecordReceiptResponse{Version: h.action.Version, AcceptedSeq: 2}), nil
}

func launchCLI(t *testing.T, h *cliHost, cfg Config) (*websocket.Conn, *websocket.Conn, func(uint64)) {
	t.Helper()
	receiptToken := strings.Repeat("h", 36)
	mux := http.NewServeMux()
	mux.Handle(rpc.NewLeaseServiceHandler(h))
	mux.Handle(rpc.NewAdapterServiceHandler(h))
	mux.Handle(rpc.NewActionServiceHandler(h))
	mux.HandleFunc("POST /api/agent/device-tool-completion", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			OperationID, ActionID, DispatchID, ToolCallID string
			Result                                        json.RawMessage
		}
		if r.Header.Get("Authorization") != "Bearer "+receiptToken || json.NewDecoder(r.Body).Decode(&body) != nil || body.OperationID != "op1" || body.ToolCallID != device.DelegatedCallID("op1") {
			t.Error("bad device callback")
			w.WriteHeader(401)
			return
		}
		req := device.Request{ActionID: body.ActionID, DispatchID: body.DispatchID}
		receipt := deviceReceipt(req, time.Now().UnixMilli(), device.Result{Status: "completed", Result: body.Result})
		if _, err := h.RecordReceipt(r.Context(), connect.NewRequest(&v1.RecordReceiptRequest{Receipt: receipt})); err != nil {
			t.Error(err)
		}
		w.WriteHeader(204)
	})
	host := httptest.NewServer(mux)
	t.Cleanup(host.Close)
	secret := strings.Repeat("k", 36)
	gw, err := gateway.New(gateway.Config{JWTSecret: secret, ServiceToken: cfg.GatewayToken, DeviceRouteVersion: 5, CheckpointRedisURL: cfg.CheckpointRedisURL, DeploymentID: cfg.DeploymentID, ReceiptToken: receiptToken, HostURL: host.URL})
	if err != nil {
		t.Fatal(err)
	}
	edge := httptest.NewServer(gw)
	t.Cleanup(func() { _ = gw.Close(); edge.Close() })
	cfg.HostURL, cfg.AdapterURL, cfg.GatewayURL = host.URL, host.URL, edge.URL
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	t.Cleanup(cancel)
	now := time.Now()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iss": "urn:lobehub:loop", "aud": "urn:lobehub:loop:device", "deviceId": "laptop", "sub": "owner", "iat": now.Unix(), "exp": now.Add(time.Minute).Unix()}).SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	ws, _, err := websocket.Dial(ctx, edge.URL+"/ws?engine=go-v1&userId=owner&deviceId=laptop&platform=test", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	if err := wsjson.Write(ctx, ws, map[string]any{"type": "auth", "tokenType": "jwt", "token": token}); err != nil {
		t.Fatal(err)
	}
	var ack struct{ Type string }
	if err := wsjson.Read(ctx, ws, &ack); err != nil || ack.Type != "auth_success" {
		t.Fatalf("auth failed %s %v", ack.Type, err)
	}
	browser := subscribe(t, ctx, cfg, secret)
	h.endpoints = h
	h.plan.TracePrefix = traceRoot("", "owner", "op1")
	h.plan.TraceExpiresAtMs = time.Now().Add(24 * time.Hour).UnixMilli()
	svc, client := start(t, cfg)
	h.archive = captureTrace(t, svc)
	return ws, browser, func(seq uint64) { h.submit(t, client, cfg, seq) }
}

func TestDelegatedCLIExecution(t *testing.T) {
	for _, scenario := range []string{"immediate", "handoff", "stop", "deadline", "lost", "registration", "error", "interrupted"} {
		t.Run(scenario, func(t *testing.T) {
			h := &cliHost{planHost: &planHost{t: t, scenario: scenario, plan: delegationPlan(), done: make(chan struct{}), parked: make(chan struct{}), first: make(chan struct{})}}
			h.plan.Gateway = &v1.GatewayRoute{Engine: "go-v1", Mode: "standalone", AgentAuthority: "go", AgentRouteVersion: 1, DeviceAuthority: "go", DeviceRouteVersion: 5}
			cfg := Config{CheckpointRedisURL: testredis.URL(t), DeploymentID: newID(), ServiceToken: strings.Repeat("s", 36), GatewayToken: strings.Repeat("g", 36)}
			if scenario == "deadline" {
				h.plan.Budget.DeadlineMs = time.Now().Add(2 * time.Second).UnixMilli()
			}
			ws, browser, wake := launchCLI(t, h, cfg)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			wake(1)
			var frame struct {
				Type, RequestID, OperationID string
				Completion                   struct{ ToolCallID string }
				ToolCall                     struct{ ApiName, Identifier, Arguments string }
			}
			if err := wsjson.Read(ctx, ws, &frame); err != nil || frame.Type != "tool_call_request" || frame.OperationID != "op1" || frame.Completion.ToolCallID != device.DelegatedCallID("op1") || frame.ToolCall.ApiName != device.DelegatedTool || frame.ToolCall.Identifier != device.DelegatedNamespace || frame.ToolCall.Arguments != delegateArgs {
				t.Fatalf("unbound device frame: %v", err)
			}
			expected := "stop"
			ended := scenario == "stop" || scenario == "deadline"
			pending := scenario == "handoff" || ended
			result := delegateDone
			if scenario == "error" || scenario == "interrupted" {
				expected = scenario
				result = strings.NewReplacer("true", "false", "stop", scenario).Replace(delegateDone)
			}
			if pending {
				result = `{"success":true,"content":"","state":{"completionWatch":true}}`
			}
			if err := wsjson.Write(ctx, ws, map[string]any{"type": "tool_call_response", "requestId": frame.RequestID, "result": json.RawMessage(result)}); err != nil {
				t.Fatal(err)
			}
			if pending {
				await(t, h.parked)
				h.mu.Lock()
				if h.waiting.NextRun != 1 || bytes.Contains(h.waiting.Checkpoint, []byte("private-")) || len(h.waiting.Actions) > 0 {
					t.Error("park leaked execution data to the host")
				}
				if scenario == "stop" {
					h.commands = append(h.commands, &v1.Command{Kind: "stop", CommandId: "stop", Seq: 2})
				}
				if ended {
					expected = "interrupted"
				}
				h.mu.Unlock()
				if !ended {
					if err := wsjson.Write(ctx, ws, map[string]any{"type": "tool_call_completion", "operationId": "op1", "toolCallId": frame.Completion.ToolCallID, "result": json.RawMessage(delegateDone)}); err != nil {
						t.Fatal(err)
					}
					var ack struct{ Type, Status string }
					if err := wsjson.Read(ctx, ws, &ack); err != nil || ack.Type != "tool_call_completion_ack" || ack.Status != "delivered" {
						t.Fatalf("uncommitted receipt %v %+v", err, ack)
					}
				}
				if scenario != "deadline" {
					wake(2)
				}
				if ended {
					var stop struct{ Type, RequestID string }
					if err := wsjson.Read(ctx, ws, &stop); err != nil || stop.Type != "tool_call_cancel" || stop.RequestID != frame.RequestID {
						t.Fatalf("wrong cancellation %v", err)
					}
				}
			}
			await(t, h.done)
			h.awaitDiagnostics(t)
			for {
				_, b, err := browser.Read(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(b, []byte("private-")) || bytes.Contains(b, []byte("secret-grant")) {
					t.Fatal("launch data leaked to subscriber")
				}
				if bytes.Contains(b, []byte("session_complete")) {
					break
				}
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			registrations := 1
			if scenario == "registration" {
				registrations = 2
			}
			if h.registrations != registrations || h.grants != 1 || h.invoked != 0 || len(h.input) != 0 || len(h.traces) != 1 || h.traces[0].Type != "call_tool" {
				t.Fatal("duplicated dispatch or synthetic model call")
			}
			if h.action.GetProposal().GetIterationNo() != 1 {
				t.Fatal("delegation did not start in the first iteration")
			}
			assertTraceIteration(t, h.traces[0], 1, h.action.Proposal.AttemptId)
			if bytes.Contains(h.traces[0].Payload, []byte("private-")) {
				t.Fatal("private values leaked to trace")
			}
			if scenario == "lost" && (len(h.submitted) != 2 || !proto.Equal(h.submitted[0], h.submitted[1])) {
				t.Fatal("changed commit after uncertain reply")
			}
			out := h.submitted[0].GetResult()
			if (out.ErrorMessage != "") != (expected == "error") {
				t.Error("incorrect failure projection")
			}
			if out.FinishReason != expected || out.OutputText != "" || len(out.Runs) != 0 || len(out.Actions) != 0 || !slices.Contains(features(), delegatedFeature) {
				t.Fatal("wrong external terminal projection")
			}
		})
	}
}

func TestDelegatedRecoveryCoordinatesNeverGrant(t *testing.T) {
	p := delegatedProposal("op1", delegationPlan())
	a := &v1.Action{Executor: "device", Proposal: p, Status: "approved", Version: 1}
	binding := &v1.DeviceBinding{ActionId: p.ActionId, GatewayDigest: fingerprint([]byte("private-edge")), SessionEpoch: 71, RouteVersion: 17}
	tr := &turn{j: &job{Turn: "op1"}, input: &v1.AcquireResponse{Recovery: &v1.Recovery{Actions: []*v1.Action{a}}}, state: &v1.RecoveryDelta{DeviceBindings: []*v1.DeviceBinding{binding}}}
	tr.retainDeviceBindings()
	if len(tr.devices) != 0 || len(tr.state.DeviceBindings) != 0 {
		t.Fatal("unclaimed action accepted another session's binding")
	}
	tr.state.DeviceBindings = []*v1.DeviceBinding{binding}
	a.Status = "claimed"
	tr.retainDeviceBindings()
	if len(tr.devices) != 0 || len(tr.state.DeviceBindings) != 1 {
		t.Fatal("restored coordinates gained execution authority")
	}
	r := device.Request{OperationID: "op1", ToolCallID: p.Call.Id}
	for _, raw := range []string{strings.Replace(delegateDone, "private-session", "stale-session", 1), strings.Replace(delegateDone, `"content":""`, `"content":"unsafe"`, 1)} {
		if boundReceipt(r, p, 1, device.Result{Status: "completed", Result: json.RawMessage(raw)}) != nil {
			t.Fatal("accepted a stale or unsafe remote result")
		}
	}
}
