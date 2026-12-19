package worker

import (
	"context"
	"google.golang.org/protobuf/proto"
	"net/http/httptest"
	"path/filepath"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

func TestVisitorCapabilityAndSnapshot(t *testing.T) {
	s := &Service{}
	j := &job{Generation: 1, Operation: "shared", User: "owner", Revision: 7, Epoch: 1}
	input := &v1.AcquireResponse{Plan: &v1.Plan{Generation: 1, Route: &v1.Route{Model: "m", Provider: "p"}, Budget: &v1.Budget{}, Versions: &v1.Versions{}}, AcceptedSeq: 1, ViewScope: "visitor", ViewerUserId: proto.String("viewer")}
	active := turn{Service: s, j: j, input: input}
	if active.restore() == nil {
		t.Fatal("visitor without capability")
	}
	input.Plan.Features = []string{"visitor.v1"}
	input.ViewScope = ""
	if active.restore() == nil {
		t.Fatal("visitor capability downgraded to owner")
	}
	input.ViewScope = "visitor"
	if err := active.restore(); err != nil {
		t.Fatal(err)
	}
	view := s.newView(j)
	view.text("private attempt", "private answer")
	view.action(t.Context(), nil, j, &v1.Action{Proposal: &v1.Proposal{ActionId: "tool", Call: &v1.ToolCall{Id: "private"}}})
	view.status(t.Context(), nil, j, "running")
	for _, entry := range []struct {
		user, scope string
		allowed     bool
	}{{"viewer", "visitor", true}, {"other", "visitor", false}, {"owner", "owner", false}, {"viewer", "workspace", false}} {
		q := &v1.SnapshotRequest{OperationId: j.Operation, UserId: entry.user, Scope: entry.scope, Generation: 1, Epoch: 1, HistoryRev: 7}
		res, err := s.GetSnapshot(t.Context(), request(q, ""))
		if err != nil || res.Msg.Invalidated == entry.allowed || res.Msg.Text != "" || res.Msg.AttemptId != "" || len(res.Msg.Actions) != 0 || entry.allowed && res.Msg.ViewSeq != 1 {
			t.Fatalf("invalid restricted snapshot %v: %v", res, err)
		}
	}
}

func TestLiveViewRequiresMatchingScopeRevisionAndEpoch(t *testing.T) {
	_, cfg, _ := fixture(t)
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(context.Background()) })
	web := httptest.NewServer(s.Handler())
	defer web.Close()
	c := rpc.NewViewServiceClient(web.Client(), web.URL)
	ctx := t.Context()
	cap := &v1.CapabilitiesRequest{Protocol: protocol, Required: []string{"turn.v1", "later.v2"}}
	if _, err = c.Capabilities(ctx, request(cap, "invalid")); err == nil {
		t.Fatal("anonymous capability query")
	}
	res, err := c.Capabilities(ctx, request(cap, cfg.ServiceToken))
	if err != nil || len(res.Msg.Missing) != 1 || res.Msg.Missing[0] != "later.v2" {
		t.Fatal(err, res)
	}
	j := &job{Operation: "op", Turn: "turn", Generation: 3, Epoch: 2, User: "user", Workspace: "space", Revision: 6}
	v := s.newView(j)
	v.text("attempt", "visible")
	v.action(ctx, nil, j, &v1.Action{Proposal: &v1.Proposal{ActionId: "a", Call: &v1.ToolCall{Id: "call", Signature: "hidden"}, DispatchId: "secret"}, Version: 1})
	q := &v1.SnapshotRequest{OperationId: "op", UserId: "user", WorkspaceId: "space", Scope: "owner", HistoryRev: 6, Generation: 3, Epoch: 2}
	check := func(invalid bool) {
		t.Helper()
		reply, err := c.GetSnapshot(ctx, request(q, cfg.ServiceToken))
		if err != nil || reply.Msg.Invalidated != invalid {
			t.Fatal(err, reply)
		}
		if invalid {
			if reply.Msg.Text != "" || len(reply.Msg.Actions) != 0 {
				t.Fatal("data on invalid view")
			}
		} else if reply.Msg.Text != "visible" || reply.Msg.ViewSeq != 1 || len(reply.Msg.Actions) != 1 || reply.Msg.Actions[0].Proposal.Call.Signature != "" || reply.Msg.Actions[0].Proposal.DispatchId != "" {
			t.Fatal("bad projection")
		}
	}
	check(false)
	q.Epoch--
	check(true)
	q.Epoch++
	q.HistoryRev++
	check(true)
	q.HistoryRev--
	q.WorkspaceId = "other"
	check(true)
	q.WorkspaceId = "space"
	q.UserId = "other"
	check(true)
	q.UserId = "user"
	q.Scope = "share"
	check(true)
	q.Scope = "owner"
	q.ViewSeq = 20
	check(true)
	q.ViewSeq = 0
	s.views.Delete("op")
	check(true)
}

func TestParkRacingWithWakePreservesDurableInbox(t *testing.T) {
	store, err := openJournal(filepath.Join(t.TempDir(), "queue"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err = store.enqueue(wake()); err != nil {
		t.Fatal(err)
	}
	j, err := store.next(nil)
	if err != nil || j == nil {
		t.Fatal(err)
	}
	newer := wake()
	newer.Kind = "command"
	newer.AcceptedSeq = 4
	if err = store.enqueue(newer); err != nil {
		t.Fatal(err)
	}
	if highest, err := store.enqueueTarget(wake()); err != nil || highest != 4 {
		t.Fatal(highest, err)
	}
	j.Phase = parked
	if err = store.update(j, 0); err != nil {
		t.Fatal(err)
	}
	if store.target(j) != 4 {
		t.Fatal("stale checkpoint reset target")
	}
	if err = store.remove(j, ""); err != nil {
		t.Fatal(err)
	}
	next, err := store.next(nil)
	if err != nil || next == nil || next.ClaimID == j.ClaimID || next.Phase != claim || next.Seen != 4 {
		t.Fatal("park lost accepted input", err, next)
	}
}
