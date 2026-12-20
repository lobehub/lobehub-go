package gateway

import (
	"fmt"
	"testing"
)

func TestSuccessorDiscovery(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		s := newTestServer(t)
		testSuccessor(t, s, s)
	})
	t.Run("replica", func(t *testing.T) {
		cfg := replicaConfig(t)
		testSuccessor(t, replica(t, cfg), replica(t, cfg))
	})
}

func testSuccessor(t *testing.T, writer, reader *testServer) {
	t.Helper()
	// No original operation, Worker or subscription survives. A hint can
	// awaken an authorized window but grants no permission to read the turn.
	owner := reader.dial(t, "owner")
	workspace := reader.scopedSocket(t, "member", "workspace", "op_go_t2")
	other := reader.dial(t, "other")
	init := Init{OperationID: "op_go_t2", Epoch: 1, StreamID: "new", UserID: "owner", TopicID: "topic", OriginActionID: "approval", HistoryRev: 76}
	reject := func(q Init) {
		t.Helper()
		if p, err := Open(t.Context(), writer.url, writer.cfg.ServiceToken, q); err == nil {
			_ = p.Close()
			t.Fatal("accepted invalid successor", q)
		}
	}
	for i := range 5 {
		invalid := init
		invalid.OperationID = fmt.Sprintf("op_go_bad%d", i)
		switch i {
		case 0:
			invalid.HistoryRev = 0
		case 1:
			invalid.OriginActionID = ""
		case 2:
			invalid.HistoryRev = 1 << 53
		case 3:
			invalid.TopicID = ""
		case 4:
			invalid.Scope = "visitor"
		}
		reject(invalid)
	}
	writer.publisher(t, init)
	msg := read(t, owner, "op_lifecycle")
	meta, _ := msg["meta"].(map[string]any)
	if msg["operationId"] != init.OperationID || msg["status"] != "running" || meta["topicId"] != "topic" || meta["originActionId"] != "approval" || meta["historyRev"] != float64(76) {
		t.Fatal(msg)
	}
	write(t, workspace, request{Type: "heartbeat"})
	read(t, workspace, "heartbeat_ack")
	write(t, other, request{Type: "heartbeat"})
	read(t, other, "heartbeat_ack")
	changed := init
	changed.HistoryRev++
	reject(changed)
	changed = init
	changed.OriginActionID = "different"
	reject(changed)
	writer.publisher(t, init)
	write(t, owner, request{Type: "heartbeat"})
	read(t, owner, "heartbeat_ack")
}
