package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type publishedEvent struct {
	ID    string
	Raw   string
	Type  string
	Text  string
	Start int
}

// flakyGateway acknowledges publications while up and can drop every
// connection, or lose one acknowledgement after accepting the event.
type flakyGateway struct {
	mu      sync.Mutex
	up      bool
	conns   []*websocket.Conn
	events  []publishedEvent
	ended   int
	opens   int
	refused int
	loseAck string // event type whose next acknowledgement is lost
}

func newFlakyGateway(t *testing.T, s *Service, up bool) *flakyGateway {
	t.Helper()
	g := &flakyGateway{up: up}
	server := httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(server.Close)
	s.cfg.GatewayURL = server.URL
	return g
}

func (g *flakyGateway) serve(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	if !g.up {
		g.refused++
		g.mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	g.mu.Unlock()
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(2 << 20)
	g.mu.Lock()
	g.conns = append(g.conns, conn)
	g.opens++
	g.mu.Unlock()
	for {
		var f struct {
			Type    string          `json:"type"`
			EventID string          `json:"eventId"`
			Event   json.RawMessage `json:"event"`
		}
		if wsjson.Read(context.Background(), conn, &f) != nil {
			return
		}
		lost := false
		if f.Type != "open" {
			var e struct {
				Type string `json:"type"`
				Data struct {
					Content    string `json:"content"`
					TextOffset int    `json:"textOffset"`
				} `json:"data"`
			}
			_ = json.Unmarshal(f.Event, &e)
			g.mu.Lock()
			g.events = append(g.events, publishedEvent{ID: f.EventID, Raw: string(f.Event), Type: e.Type, Text: e.Data.Content, Start: e.Data.TextOffset})
			if f.Type == "end" {
				g.ended++
			}
			if lost = g.loseAck == e.Type; lost {
				g.loseAck = ""
			}
			g.mu.Unlock()
		}
		if lost || wsjson.Write(context.Background(), conn, map[string]any{"type": "ack", "eventId": f.EventID}) != nil {
			return
		}
	}
}

func (g *flakyGateway) set(up bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.up = up
	if !up {
		for _, c := range g.conns {
			_ = c.CloseNow()
		}
		g.conns = nil
	}
}

func (g *flakyGateway) snapshot() ([]publishedEvent, int, int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.events), g.ended, g.refused
}

func (g *flakyGateway) wait(t *testing.T, what string, ok func([]publishedEvent, int, int) bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok(g.snapshot()) {
			return
		}
	}
	events, ended, refused := g.snapshot()
	t.Fatal("timed out waiting for ", what, " events=", len(events), " ended=", ended, " refused=", refused)
}

// text rebuilds the answer as a browser does and rejects any gap.
func (g *flakyGateway) text(t *testing.T) string {
	t.Helper()
	events, _, _ := g.snapshot()
	byID := map[string]string{}
	text := ""
	for _, e := range events {
		if old, ok := byID[e.ID]; ok && old != e.Raw {
			t.Fatal("retried event changed", e.ID)
		}
		byID[e.ID] = e.Raw
		if e.Type != "stream_chunk" {
			continue
		}
		if e.Start > len(text) {
			t.Fatal("live text has a gap", e.Start, len(text))
		}
		if end := e.Start + len(e.Text); end > len(text) {
			text += e.Text[len(text)-e.Start:]
		}
	}
	return text
}

func hasText(events []publishedEvent, _, _ int) bool {
	return slices.ContainsFunc(events, func(e publishedEvent) bool { return e.Type == "stream_chunk" })
}

func TestLiveAnswerResumesAfterGatewayRestart(t *testing.T) {
	h, s, send := newSlowHost(t, "gateway-restart")
	h.frames = 40
	g := newFlakyGateway(t, s, true)
	send(1)
	g.wait(t, "live text", hasText)
	g.set(false)
	time.Sleep(300 * time.Millisecond)
	events, _, _ := g.snapshot()
	g.set(true)
	g.wait(t, "resumed text", func(now []publishedEvent, ended, _ int) bool {
		return ended == 0 && slices.ContainsFunc(now[len(events):], func(e publishedEvent) bool { return e.Type == "stream_chunk" })
	})
	result := h.result(t)
	g.wait(t, "terminal event", func(_ []publishedEvent, ended, _ int) bool { return ended == 1 })
	if want := strings.Repeat("x", h.frames); result.OutputText != want || g.text(t) != want {
		t.Fatal("live answer is incomplete", result.OutputText, g.text(t))
	}
}

func TestLostPublishAcknowledgementIsReplayed(t *testing.T) {
	h, s, send := newSlowHost(t, "lost-ack")
	h.frames = 40
	g := newFlakyGateway(t, s, true)
	g.loseAck = "stream_start"
	send(1)
	h.result(t)
	g.wait(t, "terminal event", func(_ []publishedEvent, ended, _ int) bool { return ended == 1 })
	if got := g.text(t); got != strings.Repeat("x", h.frames) {
		t.Fatal("live answer is incomplete", got)
	}
	events, _, _ := g.snapshot()
	starts := 0
	for _, e := range events {
		if e.Type == "stream_start" {
			starts++
		}
	}
	if starts != 2 {
		t.Fatal("unacknowledged start was not replayed", starts)
	}
}

func TestTurnCompletesWithoutGateway(t *testing.T) {
	h, s, send := newSlowHost(t, "no-gateway")
	g := newFlakyGateway(t, s, false)
	send(1)
	if result := h.result(t); result.OutputText != strings.Repeat("x", h.frames) || result.ErrorMessage != "" {
		t.Fatal("gateway outage changed the answer", result.FinishReason)
	}
	waitPhase(t, s, notifying)
	g.set(true)
	g.wait(t, "terminal event", func(_ []publishedEvent, ended, _ int) bool { return ended == 1 })
}

func TestStopSettlesWithoutGateway(t *testing.T) {
	h, s, send := newSlowHost(t, "stop-without-gateway")
	h.frames = 200
	newFlakyGateway(t, s, false)
	send(1)
	await(t, h.started)
	h.mu.Lock()
	h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "stop-2", Kind: "stop"})
	h.mu.Unlock()
	send(2)
	if result := h.result(t); result.FinishReason != "interrupted" && result.FinishReason != "stopped" {
		t.Fatal("stop did not settle", result.FinishReason)
	}
}

// The previous engine streamed the reply of a share run to its visitor with
// the creator's model and provider removed.
func TestVisitorFollowsTheReplyWithoutPrivateFields(t *testing.T) {
	h, s, send := newSlowHost(t, "visitor-text")
	h.viewer = "viewer"
	h.plan.Features = append(h.plan.Features, "visitor.v1")
	h.calls = []*v1.ToolCall{{Id: "call-1", Name: "lookup", ArgumentsJson: `{"query":"private-argument"}`}}
	g := newFlakyGateway(t, s, true)
	send(1)
	h.result(t)
	g.wait(t, "terminal event", func(_ []publishedEvent, ended, _ int) bool { return ended == 1 })
	events, _, _ := g.snapshot()
	text, cues, seen := "", 0, map[string]bool{}
	for i, e := range events {
		if seen[e.ID] {
			continue
		}
		seen[e.ID] = true
		for _, private := range []string{`"model"`, `"provider"`, "private-argument", "action.updated", "context.updated", "owner"} {
			if strings.Contains(e.Raw, private) {
				t.Fatal("a visitor received ", private, " in ", e.Raw)
			}
		}
		switch e.Type {
		case "stream_chunk":
			text += e.Text
		case "loop_view":
			if text != "" && i < len(events)-3 {
				cues++
			}
		}
	}
	if want := strings.Repeat("x", 2*h.frames); text != want {
		t.Fatal("the visitor did not see the whole reply", text)
	}
	if cues == 0 {
		t.Fatal("the visitor was not told that a call changed the transcript")
	}
}
