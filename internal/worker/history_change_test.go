package worker

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The host keeps authorizing a turn whose older history was edited. The turn
// finishes on the history it started from.
func TestHistoryEditDoesNotEndTurn(t *testing.T) {
	h, _, send := newSlowHost(t, "history-edit")
	send(1)
	await(t, h.started)
	h.mu.Lock()
	h.edits = 1
	h.mu.Unlock()
	result := h.result(t)
	if result.ErrorMessage != "" || result.OutputText != strings.Repeat("x", h.frames) {
		t.Fatal("history edit ended the turn", result.FinishReason, result.OutputText)
	}
}

func TestHistoryEditDoesNotEndParkedTurn(t *testing.T) {
	h, s, send := newPlanHost(t, "approval")
	send(1)
	await(t, h.parked)
	waitPhase(t, s, parked)
	h.mu.Lock()
	h.edits = 1
	h.action.Version++
	h.action.Status = "approved"
	h.commands = append(h.commands, &v1.Command{Seq: 2, CommandId: "approve", Kind: "decision", Action: h.action})
	h.mu.Unlock()
	send(2)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	if result := h.submitted[0].GetResult(); result.ErrorMessage != "" || len(result.Runs) != 2 || len(h.input[1].Messages) != 3 {
		t.Fatal("edited history changed the resumed turn", result.FinishReason, len(result.Runs))
	}
}

// HISTORY_CHANGED is reserved for a branch taken over by another turn and for
// a deleted topic or source message. Retrying cannot restore either.
func TestConfirmedHistoryChangeEndsTurn(t *testing.T) {
	changed := connect.NewError(connect.CodeAborted, errors.New("HISTORY_CHANGED"))
	t.Run("answering", func(t *testing.T) {
		h, s, send := newSlowHost(t, "answering")
		h.frames = 100
		h.sync = func(int32) (*v1.SyncResponse, error) { return nil, changed }
		send(1)
		await(t, h.started)
		waitPhase(t, s, "rejected")
	})
	t.Run("saving", func(t *testing.T) {
		h, s, send := newPlanHost(t, "tool")
		h.progressErr = changed
		send(1)
		waitPhase(t, s, "rejected")
		if h.invoked != 0 {
			t.Fatal("started a tool for a branch that was taken over")
		}
	})
}
