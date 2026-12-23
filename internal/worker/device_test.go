package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/device"
)

type receiptHost struct {
	rpc.LeaseServiceClient
	rpc.ActionServiceClient
	t        *testing.T
	scenario string
	expected *v1.ClaimRequest
	action   *v1.Action
	receipt  *v1.RecordReceiptRequest
	claims   int
}

func (h *receiptHost) Claim(_ context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	h.claims++
	if !proto.Equal(h.expected, r.Msg) {
		h.t.Error("changed claim identity")
	}
	if h.scenario == "revoked" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("revoked"))
	}
	return connect.NewResponse(&v1.ClaimResponse{AlreadyDispatched: h.scenario != "fresh", DispatchId: h.action.Proposal.DispatchId, Action: proto.CloneOf(h.action), Grant: "renewed", ExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}), nil
}
func (h *receiptHost) RecordReceipt(_ context.Context, r *connect.Request[v1.RecordReceiptRequest]) (*connect.Response[v1.RecordReceiptResponse], error) {
	if h.receipt != nil {
		h.t.Error("duplicate receipt")
	}
	h.receipt = r.Msg
	return connect.NewResponse(&v1.RecordReceiptResponse{Version: 7}), nil
}
func (h *receiptHost) Sync(_ context.Context, req *connect.Request[v1.SyncRequest]) (*connect.Response[v1.SyncResponse], error) {
	return connect.NewResponse(&v1.SyncResponse{HistoryRev: req.Msg.HistoryRev, AcceptedSeq: req.Msg.LastApplied}), nil
}

func TestRecoveredDeviceOnlyProbesOriginalDispatch(t *testing.T) {
	for _, scenario := range []string{"completed", "shared", "offline", "unknown", "changed", "revoked", "fresh", "malformed", "cancelled"} {
		t.Run(scenario, func(t *testing.T) {
			tr := localJournal(t)
			token := strings.Repeat("g", 32)
			var probes atomic.Int32
			turnID := tr.j.Turn
			subject := tr.j.User
			if scenario == "shared" {
				tr.j.Workspace = "ws"
				tr.input.WorkspaceId = &tr.j.Workspace
				subject = "machine-owner"
			}
			workspace := tr.j.Workspace
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token || r.URL.Path != "/internal/v1/device" {
					t.Error("unexpected credential or path")
					http.Error(w, "invalid", 403)
					return
				}
				c, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.CloseNow()
				var in struct {
					Type    string
					Request device.Request
				}
				if err = wsjson.Read(r.Context(), c, &in); err != nil {
					t.Error(err)
					return
				}
				probes.Add(1)
				q := in.Request
				if in.Type != "probe" || q.ActionID != "a" || q.OperationID != turnID || q.ToolCallID != "call" || q.DispatchID != "d" || q.UserID != subject || q.WorkspaceID != workspace || q.DeviceID != "pc" || q.RouteVersion != 7 || q.SessionEpoch != 8 || q.ToolName != "" || len(q.Arguments) > 0 || q.DeadlineMS != 0 {
					t.Error("not an identity-only probe of the original dispatch")
				}
				outcome := device.Result{Status: scenario, Result: json.RawMessage(`{"success":true,"content":"ok"}`)}
				if scenario == "shared" {
					outcome.Status = "completed"
				}
				if scenario == "malformed" {
					outcome.Status = "completed"
					outcome.Result = json.RawMessage(`{}`)
				}
				if err = wsjson.Write(r.Context(), c, map[string]any{"result": outcome}); err != nil {
					t.Error(err)
				}
			}))
			defer gateway.Close()
			tr.cfg.GatewayURL, tr.cfg.GatewayToken = gateway.URL, token
			p := &v1.Proposal{OriginTurn: turnID, OwnerTurn: turnID, ActionId: "a", DispatchId: "d", Call: fakeCall("call"), Target: "pc", ArgsDigest: sum([]byte("arguments"))}
			if scenario == "shared" {
				p.DeviceOwnerId = subject
			}
			a := &v1.Action{Proposal: p, Version: 6, Executor: "device", Status: "claimed"}
			host := &receiptHost{t: t, expected: claimRequest(tr.j, p, "device", 5), action: a, scenario: scenario}
			tr.actions, tr.host = host, host
			tr.action(a)
			tr.devices = map[string]deviceBinding{"a": {Gateway: fingerprint([]byte(gateway.URL)), Route: 7, Session: 8, Version: 5, Started: 102}}
			tr.state.NextIntent = "actions"
			if err := tr.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			tr = reopenLocal(t, tr)
			host.expected.Epoch = tr.j.Epoch
			if len(tr.devices) != 1 {
				t.Fatal("lost dispatch binding")
			}
			if scenario == "changed" {
				tr.cfg.GatewayURL += "/new"
			}
			if err := tr.probeDevices(t.Context()); err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "changed":
				if host.claims != 0 || probes.Load() != 0 || host.receipt != nil {
					t.Error("retargeted dispatch")
				}
			case "revoked", "fresh":
				if host.claims != 1 || probes.Load() != 0 || host.receipt != nil {
					t.Error("queried without permission")
				}
			default:
				if host.claims != 1 || probes.Load() != 1 {
					t.Error("failed to probe exactly once")
				}
				if scenario == "shared" {
					if host.receipt.GetReceipt().GetStatus() != "completed" || tr.j.User != "user" {
						t.Fatal("shared device receipt not delivered to actor")
					}
				} else if scenario == "completed" || scenario == "cancelled" {
					rec := host.receipt.GetReceipt()
					if host.receipt.GetGrant() != "renewed" || rec.GetStartedAtMs() != 102 || rec.GetStatus() != scenario || rec.GetDispatchId() != "d" || rec.GetActionId() != "a" {
						t.Fatal("wrong recovered evidence")
					}
					tr.action(&v1.Action{Proposal: p, Status: scenario, Version: 7, Receipt: rec})
					if err := tr.checkpoint(running); err != nil {
						t.Fatal(err)
					}
					if len(reopenLocal(t, tr).devices) != 0 {
						t.Error("still probing a completed action")
					}
				} else if host.receipt != nil {
					t.Error("synthesized evidence")
				}
			}
		})
	}
}
