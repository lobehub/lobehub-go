package worker

import (
	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"testing"
	"time"
)

func TestOwnerStopBeforeFirstTokenCommitsWithoutReplay(t *testing.T) {
	h, cfg, _ := fixture(t)
	h.waitForStop = make(chan struct{})
	_, client := start(t, cfg)
	_, other := start(t, cfg)
	if _, err := client.Start(t.Context(), request(admission(wake(), dispatchPlan()), cfg.ServiceToken)); err != nil {
		t.Fatal(err)
	}
	await(t, h.waitForStop)
	q := &v1.AppendRequest{TurnId: "op1", Generation: 1, Wake: true, Command: &v1.Command{CommandId: "stop", Kind: "stop"}}
	if _, err := other.Append(t.Context(), request(q, cfg.ServiceToken)); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		h.mu.Lock()
		result := h.commit
		h.mu.Unlock()
		if result == nil {
			continue
		}
		if h.attempts.Load() != 1 || result.SeenSeq != 2 || result.GetResult().FinishReason != "stopped" {
			t.Fatal("stop lost")
		}
		if _, err := client.Append(t.Context(), request(&v1.AppendRequest{TurnId: "op1", Generation: 1, Command: &v1.Command{}}, cfg.ServiceToken)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("stop failed to cancel provider")
}
