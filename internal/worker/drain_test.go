package worker

import (
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// release drains a worker as a rollout does and cancels what is left when
// the grace period ends.
func release(t *testing.T, s *Service, grace time.Duration) {
	t.Helper()
	s.Drain()
	timer := time.AfterFunc(grace, s.cancel)
	t.Cleanup(func() { timer.Stop() })
}

func TestDrainingWorkerHandsOverBetweenSteps(t *testing.T) {
	h, old, send := newSlowHost(t, "rollout")
	h.frames, h.calls = 15, []*v1.ToolCall{{Name: "lookup", Id: "call", ArgumentsJson: "{}"}}
	send(1)
	await(t, h.started)
	next, _ := start(t, old.cfg)
	captureTrace(t, next)
	// Enough for the answer in flight, not for the rest of the turn.
	release(t, old, 2500*time.Millisecond)
	result := h.result(t)
	if result.ErrorMessage != "" || result.FinishReason != "stop" || len(result.Runs) != 2 || h.attempts.Load() != 2 {
		t.Fatal("rollout interrupted the turn", result.FinishReason, len(result.Runs), h.attempts.Load())
	}
	for _, run := range result.Runs {
		if run.ErrorClass != "" || run.Response.Content != strings.Repeat("x", h.frames) {
			t.Fatal("an answer was cut short", run.IterationNo, run.ErrorClass)
		}
	}
	if h.invoked != 1 || h.acquisitions != 2 {
		t.Fatal("tool did not run exactly once after the handover", h.invoked, h.acquisitions)
	}
}

func TestDrainingWorkerServesItsRunningTurn(t *testing.T) {
	h, old, send := newSlowHost(t, "rollout-stop")
	old.cfg.renewal = time.Minute
	h.frames = 200
	send(1)
	await(t, h.started)
	next, _ := start(t, old.cfg)
	release(t, old, time.Minute)
	time.Sleep(500 * time.Millisecond)
	// The page reads the live text through any replica.
	view, err := next.GetSnapshot(t.Context(), connect.NewRequest(&v1.SnapshotRequest{OperationId: "op1", UserId: "owner", Scope: "owner", Generation: 1, HistoryRev: 3, Epoch: 1, WorkerId: old.store.workerID}))
	if err != nil || view.Msg.Invalidated || !strings.HasPrefix(view.Msg.Text, "x") {
		t.Fatal("live answer is unreadable during a rollout", err, view)
	}
	stop := &v1.Command{Seq: 2, CommandId: "stop-2", Kind: "stop"}
	h.mu.Lock()
	h.commands = append(h.commands, stop)
	h.mu.Unlock()
	if _, err = next.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: "op1", Generation: 1, Command: stop, Wake: true})); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	h.result(t)
	if time.Since(began) > 2*time.Second {
		t.Fatal("stop waited for the answer")
	}
}
