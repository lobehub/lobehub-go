package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

// Separate databases, services and Redis clients. No sticky load balancing.
func TestSharedRemoteLiveView(t *testing.T) {
	a, b := sharedFixture(t)
	a.j.User, a.j.Workspace = "author", "space"
	a.j.ViewSeq, a.j.PublicSeq = 14, 3
	v := a.newView(a.j)
	v.text("attempt", "partial answer")
	const fields = `{"input":45}`
	v.mu.Lock()
	v.data.ContextJson = fields
	v.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	for _, p := range []*turn{a, b} {
		p.stop = make(chan struct{})
		p.wg.Add(1)
		go p.listenHints(ctx)
	}
	defer func() { cancel(); a.wg.Wait(); b.wg.Wait() }()
	q := &v1.SnapshotRequest{WorkerId: a.store.workerID, OperationId: a.j.Operation, UserId: a.j.User, WorkspaceId: a.j.Workspace, Scope: "owner", HistoryRev: a.j.Revision, Generation: a.j.Generation, Epoch: a.j.Epoch}
	get := func(req *v1.SnapshotRequest) *v1.SnapshotResponse {
		snap, err := b.GetSnapshot(ctx, request(req, ""))
		if err != nil {
			t.Fatal(err)
		}
		return snap.Msg
	}
	deadline := time.Now().Add(2 * time.Second)
	var got *v1.SnapshotResponse
	for time.Now().Before(deadline) {
		got = get(q)
		if !got.Invalidated {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got == nil || got.Invalidated || got.Text != "partial answer" || got.ContextJson != fields || got.ViewSeq != 14 || got.AttemptId != "attempt" {
		t.Fatal("foreground recovery hit the wrong worker")
	}
	for _, modify := range []func(*v1.SnapshotRequest){
		func(m *v1.SnapshotRequest) { m.WorkerId = "" },
		func(m *v1.SnapshotRequest) { m.WorkerId = "offline" },
		func(m *v1.SnapshotRequest) { m.UserId = "other" },
		func(m *v1.SnapshotRequest) { m.WorkspaceId = "different" },
		func(m *v1.SnapshotRequest) { m.Scope = "visitor" },
		func(m *v1.SnapshotRequest) { m.Epoch++ },
		func(m *v1.SnapshotRequest) { m.Generation++ },
		func(m *v1.SnapshotRequest) { m.HistoryRev++ },
		func(m *v1.SnapshotRequest) { m.ViewSeq = 15 },
	} {
		m := proto.CloneOf(q)
		modify(m)
		if g := get(m); !g.Invalidated || g.Text != "" || g.ContextJson != "" || len(g.Actions) > 0 {
			t.Fatal("exposed a mismatched snapshot")
		}
	}
	observer := proto.CloneOf(q)
	observer.Scope, observer.UserId = "workspace", "reader"
	if r := get(observer); r.Invalidated || r.ViewSeq != 3 || r.Text != "" || r.ContextJson != "" || r.AttemptId != "" {
		t.Fatal("observer gained private state")
	}
	v.text("attempt", strings.Repeat("x", 2<<20))
	if r := get(q); !r.Invalidated || r.Text != "" {
		t.Fatal("oversized snapshot was not bounded")
	}
	a.j.Scope, a.j.Viewer = "visitor", "guest"
	visitor := a.newView(a.j)
	visitor.text("sensitive", "sensitive")
	observer.Scope, observer.UserId = "visitor", "guest"
	if r := get(observer); r.Invalidated || r.ViewSeq != 3 || r.Text != "" || r.AttemptId != "" {
		t.Fatal("visitor received private state")
	}
	observer.UserId = "someone-else"
	if !get(observer).Invalidated || !get(q).Invalidated {
		t.Fatal("visitor subject changed")
	}
	a.views.Delete(q.OperationId)
	observer.UserId = "guest"
	if r := get(observer); !r.Invalidated || r.Text != "" {
		t.Fatal("served a cached view after teardown")
	}
}

func TestPeerViewCorrelation(t *testing.T) {
	c := &sharedJournal{prefix: "test:", signingKey: []byte(newID())}
	id := newID()
	reply := c.peerChannel("receiver", true)
	ch := make(chan []byte, 1)
	c.peers.pending.Store(id, ch)
	payload := []byte(id + "reply")
	for _, bad := range [][]byte{
		payload, c.signed(c.peerChannel("other", true), payload), c.signed(c.peerChannel("receiver", false), payload),
		c.signed(reply, []byte(newID()+"reply")), c.signed(reply, []byte(id)), c.signed(reply, []byte(id+strings.Repeat("a", peerViewLimit+1))),
	} {
		c.receivePeerView(reply, string(bad))
		if len(ch) != 0 {
			t.Fatal("unexpected reply accepted")
		}
	}
	authenticated := string(c.signed(reply, payload))
	c.receivePeerView(reply, authenticated)
	c.receivePeerView(reply, authenticated)
	if len(ch) != 1 || string(<-ch) != "reply" {
		t.Fatal("missing reply or replayed")
	}
	if _, ok := c.peers.pending.Load(id); ok {
		t.Fatal("stale waiter")
	}
}

func TestSharedRemoteViewStopsWaiting(t *testing.T) {
	a, b := sharedFixture(t)
	c := b.shared
	// Subscribe without answering so cancellation occurs after publication.
	sub := a.shared.db.Subscribe(t.Context(), c.peerChannel(a.store.workerID, false))
	defer sub.Close()
	if _, err := sub.Receive(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.stop = make(chan struct{})
	q := &v1.SnapshotRequest{WorkerId: a.store.workerID, OperationId: a.j.Operation, UserId: "author", Scope: "owner", HistoryRev: 1, Generation: 1, Epoch: 1}
	for _, shutdown := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		done := make(chan *v1.SnapshotResponse, 1)
		go func() { done <- b.requestPeerView(ctx, q) }()
		if _, err := sub.ReceiveMessage(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}
		if shutdown {
			close(b.stop)
		} else {
			cancel()
		}
		select {
		case got := <-done:
			if got != nil {
				cancel()
				t.Fatal("stale response")
			}
		case <-time.After(peerViewWait / 2):
			cancel()
			t.Fatal("request failed to release its slot")
		}
		cancel()
		if c.peers.reading.Load() != 0 {
			t.Fatal("reader remained after cancellation")
		}
		c.peers.pending.Range(func(_, _ any) bool { t.Fatal("waiter leaked"); return false })
	}
	if c.peers.requested.Load() != 2 || c.peers.missed.Load() != 2 {
		t.Fatal("missing peer miss counters")
	}
}
