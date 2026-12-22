package worker

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// Partner test: run the OSS server's modelNativeInterop.test.ts with
// LOOP_INTEROP_GO_DIR set to this checkout. No provider credentials needed.
type localSDK struct {
	rpc.AdapterServiceClient
	remote   rpc.AdapterServiceClient
	requests atomic.Int32
}

func (a *localSDK) StreamModel(ctx context.Context, q *connect.Request[v1.StreamModelRequest]) (*connect.ServerStreamForClient[v1.StreamModelResponse], error) {
	a.requests.Add(1)
	return a.remote.StreamModel(ctx, q)
}

// A catalog activation publishes one invalidation before handing its receipt
// to the worker. No other tool call should require a host Sync.
type activateTool struct {
	rpc.AdapterServiceClient
	host *planHost
	wake func(uint64)
}

func (a *activateTool) InvokeTool(ctx context.Context, r *connect.Request[v1.InvokeToolRequest]) (*connect.ServerStreamForClient[v1.InvokeToolResponse], error) {
	stream, err := a.AdapterServiceClient.InvokeTool(ctx, r)
	if err != nil {
		return nil, err
	}
	a.host.mu.Lock()
	reviseDirectory(a.host.plan)
	seq := uint64(len(a.host.commands) + 2)
	a.host.commands = append(a.host.commands, &v1.Command{Seq: seq, CommandId: "activation-" + fingerprint([]byte(r.Msg.DispatchId)), Kind: "invalidate"})
	a.host.mu.Unlock()
	a.wake(seq)
	return stream, nil
}

func reviseDirectory(plan *v1.Plan) {
	switch plan.Route.RouteRef {
	case "catalog":
		plan.Versions.Instructions++
		plan.Materials[2].Text += "\n" + `{"id":"document:b","filename":"guide-b.md"}`
		plan.Materials[2].Version++
		return
	case "policy":
		plan.Versions.Instructions++
		plan.Materials = []*v1.Material{{Kind: "identity", Id: "identity", Text: "identity-v5", Version: 5, Required: true}}
		return
	}
	plan.Versions.Tools++
	plan.Tools[0].Version++
	added := proto.CloneOf(plan.Tools[0])
	added.Name, added.ApiName, added.Description = "read", "read", "Read an authorized entry."
	plan.Tools = append(plan.Tools, added)
}

func TestNativeConnectRuntime(t *testing.T) {
	endpoint := os.Getenv("LOOP_INTEROP_ADAPTER_URL")
	if endpoint == "" {
		t.Skip("requires local OSS Connect fixture")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.User != nil || u.Path != "" {
		t.Fatal("expected local test adapter")
	}
	client := &http.Client{Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	t.Run("switch-and-repair", func(t *testing.T) {
		runRouteMatrix(t, rpc.NewAdapterServiceClient(client, endpoint), true)
	})
	for _, provider := range []string{"anthropic", "openai"} {
		scenarios := []string{"function", "untraced", "hosted", "mixed", "eof", "partialHosted", "catalog", "policy"}
		if provider == "anthropic" {
			scenarios = append(scenarios, "tool_addition", "reject_tool_addition")
		} else {
			scenarios = append(scenarios, "additional_tools", "reject_additional_tools", "tool_search", "reject_tool_search")
		}
		for _, scenario := range scenarios {
			t.Run(provider+"/"+scenario, func(t *testing.T) {
				h, svc, wake := newPlanHost(t, "native")
				h.plan.Route.Provider, h.plan.Route.Model = provider, "gpt-5.6-sol"
				if provider == "anthropic" {
					h.plan.Route.Model = "claude-opus-4-8"
				}
				h.plan.Route.RouteRef = scenario
				h.plan.Route.AuthorizationRef = "test-channel"
				h.plan.Tools[0].SchemaJson = `{"type":"object","properties":{"n":{"type":"number"}}}`
				h.plan.Tools[0].Description = strings.Repeat("Search authorized entries. ", 20)
				if scenario == "untraced" || scenario == "mixed" {
					h.plan.TracePolicy = "off"
				}
				delta := strings.Contains(scenario, "tool")
				materials := scenario == "catalog" || scenario == "policy"
				if materials {
					h.plan.Materials = []*v1.Material{
						{Kind: "instruction", Id: "agency", Text: "old-rule", Version: 1, Required: true},
						{Kind: "identity", Id: "identity", Text: "identity-v4", Version: 4, Required: true},
						{Kind: "catalog", Id: "documents", Origin: "agent:agent", Text: `{"id":"document:a","filename":"guide-a.md"}`, Version: 1},
					}
				}
				if delta || materials {
					h.plan.Features = append(h.plan.Features, compiler.ToolAnchorFeature)
					svc.adapter = &activateTool{AdapterServiceClient: svc.adapter, host: h, wake: wake}
				}
				actual := &localSDK{AdapterServiceClient: svc.adapter, remote: rpc.NewAdapterServiceClient(client, endpoint)}
				svc.adapter = actual
				wake(1)
				await(t, h.done)
				if h.plan.TracePolicy == "full" {
					h.awaitDiagnostics(t)
				}
				h.mu.Lock()
				defer h.mu.Unlock()
				outcome := h.submitted[0].GetResult()
				expected := int32(1)
				if scenario == "function" || scenario == "untraced" || delta || materials {
					expected = 2
					if strings.HasPrefix(scenario, "reject_") {
						expected++
					}
					if h.invoked != 1 || h.grants != 1 || outcome.FinishReason != "stop" || len(outcome.Runs) != 2 {
						t.Fatalf("grants=%d executions=%d finish=%s iterations=%d attempts=%d", h.grants, h.invoked, outcome.FinishReason, len(outcome.Runs), actual.requests.Load())
					}
				} else if h.invoked != 0 || h.action != nil || outcome.FinishReason != "error" {
					t.Fatal("unconfirmed provider operation triggered a local action")
				}
				if actual.requests.Load() != expected {
					t.Fatalf("physical attempts %d expected %d", actual.requests.Load(), expected)
				}
				if h.plan.TracePolicy == "off" && len(h.traces) > 0 {
					t.Fatal("unexpected trace")
				}
			})
		}
	}
}
