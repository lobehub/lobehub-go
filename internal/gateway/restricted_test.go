package gateway

import (
	"encoding/json"
	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"strings"
	"testing"
)

func (s *testServer) scopedSocket(t *testing.T, user, scope, op string) *websocket.Conn {
	t.Helper()
	c := userClaims{RegisteredClaims: validClaims(user), Scope: scope, OperationID: op}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(s.cfg.JWTSecret))
	if err != nil {
		t.Fatal(err)
	}
	ws, _, err := websocket.Dial(t.Context(), s.url+browserPath+"?token="+token, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	read(t, ws, "ready")
	return ws
}

func TestVisitorProjectionBindsSubjectAndOperation(t *testing.T) {
	s := newTestServer(t)
	init := Init{OperationID: "op1", UserID: "visitor", Scope: "visitor", StreamID: "s1", Epoch: 1}
	// Even an ordinary ticket for the same user cannot observe a share turn.
	unscoped := s.dial(t, "visitor")
	p := s.publisher(t, init)
	for _, other := range []*websocket.Conn{unscoped, s.scopedSocket(t, "other", "visitor", "op1"), s.scopedSocket(t, "visitor", "workspace", "op1")} {
		write(t, other, request{Type: "subscribe", OperationID: "op1"})
		read(t, other, "subscribe_failed")
	}
	visitor := s.scopedSocket(t, "visitor", "visitor", "op1")
	write(t, visitor, request{Type: "subscribe", OperationID: "op1"})
	read(t, visitor, "resume_complete")
	if p.Publish(t.Context(), "e0", event("stream_chunk", "private")) == nil {
		t.Fatal("accepted raw stream")
	}
	p = s.publisher(t, init)
	raw := json.RawMessage(`{"operationId":"op1","type":"loop_view","secret":"private","data":{"scope":"visitor","turn":"op1","generation":1,"epoch":1,"viewSeq":1,"eventId":"e1","baseRev":3,"entity":"private","entityVersion":1,"kind":"turn.updated","payload":{"status":"running","extra":"private"}}}`)
	publish(t, p, "e1", raw)
	verify := func(ws *websocket.Conn) {
		f := read(t, ws, "agent_event")
		b, _ := json.Marshal(f)
		if strings.Contains(string(b), "private") || !strings.Contains(string(b), "running") {
			t.Fatal("unsafe projection", string(b))
		}
	}
	verify(visitor)
	later := s.scopedSocket(t, "visitor", "visitor", "op1")
	write(t, later, request{Type: "subscribe", OperationID: "op1"})
	verify(later)
	read(t, later, "resume_complete")
	if err := p.End(t.Context(), "end", json.RawMessage(`{"type":"agent_runtime_end","operationId":"op1","data":{"reason":"done","secret":"private"}}`)); err != nil {
		t.Fatal(err)
	}
	for _, socket := range []*websocket.Conn{later, visitor} {
		terminal, _ := json.Marshal(read(t, socket, "agent_event"))
		if strings.Contains(string(terminal), "private") {
			t.Fatal("terminal leaked")
		}
		read(t, socket, "session_complete")
	}
}

func TestWorkspaceProjectionDoesNotContainOwnerEvents(t *testing.T) {
	s := newTestServer(t)
	p := s.publisher(t, s.init)
	publish(t, p, "chunk", event("stream_chunk", "private"))
	publish(t, p, "e1", json.RawMessage(`{"operationId":"op1","type":"loop_view","data":{"scope":"workspace","turn":"op1","generation":1,"epoch":1,"viewSeq":1,"eventId":"e1","baseRev":2,"entity":"private","entityVersion":1,"kind":"history.committed","payload":{"historyRev":3,"args":"private"}}}`))
	ws := s.scopedSocket(t, "reader", "workspace", "op1")
	write(t, ws, request{Type: "subscribe", OperationID: "op1"})
	f, _ := json.Marshal(read(t, ws, "agent_event"))
	if strings.Contains(string(f), "private") || !strings.Contains(string(f), "historyRev") {
		t.Fatal(string(f))
	}
	read(t, ws, "resume_complete")
}
