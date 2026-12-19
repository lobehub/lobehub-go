package device

import (
	"encoding/json"
	"testing"
)

func TestReplicaMissingJournalOwnerRejectsDispatch(t *testing.T) {
	home, edge := pair(t, nil)
	ws, req := edge.device(t)
	home.close()
	// Route discovery still succeeds, but a node may never silently substitute
	// a local empty ledger for an unavailable durable shard.
	if v, err := edge.Lookup(edge.ctx, owner); err != nil || !v.Online {
		t.Fatal(v, err)
	}
	if _, err := edge.Dispatch(edge.ctx, req); err == nil {
		t.Fatal("unregistered dispatch")
	}
	_ = send(edge.ctx, ws, envelope{Type: "heartbeat"})
	edge.read(t, ws, "heartbeat_ack")
	if edge.Stats().Dispatches != 0 {
		t.Fatal("work escaped before reservation")
	}
	if _, err := edge.Probe(edge.ctx, req); err == nil {
		t.Fatal("missing evidence treated as final")
	}
}

func TestReplicaTakeoverFencesOnlyThePhysicalSend(t *testing.T) {
	home, edge := pair(t, nil)
	_, req := edge.device(t)
	edge.mu.Lock()
	active := edge.online[owner]
	edge.mu.Unlock()
	first, ok := edge.fence(edge.ctx, active)
	if !ok {
		t.Fatal("first write not admitted")
	}
	second, ok := edge.fence(edge.ctx, active)
	if !ok {
		t.Fatal("independent action blocked")
	}
	first()
	if _, err := home.register(owner, nil, "test", json.RawMessage(`{}`)); err == nil {
		t.Fatal("replaced an in-flight sender")
	}
	second()
	replacement, err := home.register(owner, nil, "test", json.RawMessage(`{}`))
	if err != nil || replacement.SessionEpoch <= req.SessionEpoch {
		t.Fatal("takeover did not advance the lease", err)
	}
	if _, ok := edge.fence(edge.ctx, active); ok {
		t.Fatal("old sender reacquired the route")
	}
	if edge.current(active, true) {
		t.Fatal("stale lease renewed")
	}
	if _, err := edge.Dispatch(edge.ctx, req); err == nil {
		t.Fatal("stale command delivered")
	}
	if !home.current(replacement, true) {
		t.Fatal("stale cleanup erased the new owner")
	}
}
