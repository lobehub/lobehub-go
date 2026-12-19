package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestOwnerStopBeforeFirstTokenCommitsWithoutReplay(t *testing.T) {
	h, cfg, _ := fixture(t)
	h.waitForStop = make(chan struct{})
	h.loseAck = true
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	svc, client := start(t, cfg)
	if _, err := client.Wake(ctx, request(wake(), cfg.ServiceToken)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.waitForStop:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var event string
	svc.streamStops.Range(func(k, _ any) bool { event = k.(string); return false })
	if !strings.HasPrefix(event, "turn:stop:") {
		t.Fatal("missing stream")
	}
	q := &v1.WakeRequest{TurnId: "turn", Generation: 1, AcceptedSeq: 1, Kind: "stop", EventId: event + "stale"}
	if _, err := client.Wake(ctx, request(q, cfg.ServiceToken)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal("stale stop", err)
	}
	q.EventId = event
	if _, err := client.Wake(ctx, request(q, "wrong")); err == nil {
		t.Fatal("missing service auth")
	}
	if _, err := client.Wake(ctx, request(q, cfg.ServiceToken)); err != nil {
		t.Fatal(err)
	}
	for ctx.Err() == nil {
		h.mu.Lock()
		done := h.deliveries >= 2
		out := h.commit.GetResult()
		h.mu.Unlock()
		if done {
			if out.GetFinishReason() != "stopped" || out.ErrorMessage != "" || h.attempts.Load() != 1 {
				t.Fatal(out)
			}
			if _, ok := svc.streamStops.Load(event); ok {
				t.Fatal("stream retained")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(ctx.Err())
}
