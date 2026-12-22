package worker

import (
	"errors"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/testredis"
)

// This is an opt-in end-to-end AOF exercise. The two Redis kills occur after
// acknowledged writes, with a fresh, diskless scheduler for each recovery.
func TestRedisDoubleRestart(t *testing.T) {
	r := testredis.StartRestartable(t)
	t.Setenv("LOOP_TEST_REDIS_URL", r.URL)
	ctx := t.Context()
	old := localJournal(t)
	a := &v1.Action{Status: "claimed", Executor: "device", Version: 3, Proposal: &v1.Proposal{
		ActionId: "a", OwnerTurn: old.j.Turn, OriginTurn: old.j.Turn, DispatchId: "d", AttemptId: "original",
		IterationNo: 1, Call: &v1.ToolCall{Id: "device-call", Name: "write", ArgumentsJson: "{}"},
		DeadlineMs: time.Now().Add(time.Hour).UnixMilli(),
	}}
	old.action(a)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if err := old.store.reserve(ctx, old.j, a); err != nil {
		t.Fatal(err)
	}
	old.j.Attempt, old.j.AttemptDigest = "paid", "input-digest"
	if err := old.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	var draft draftProgress
	draft.stage(old, &v1.RunRecord{AttemptId: old.j.Attempt, IterationNo: 1, Response: &v1.ModelMessage{Role: "assistant"}}, "temporary")
	part := <-old.shared.drafts
	if err := old.shared.saveDraft(ctx, part); err != nil {
		t.Fatal(err)
	}
	if err := old.store.db.PExpire(ctx, part.keys[1], time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	cmd := &v1.Command{CommandId: "one", Kind: "followUps"}
	if resp := appendInbox(t, old.Service, cmd); resp.AcceptedSeq != 2 || resp.Duplicate {
		t.Fatal("command was not accepted")
	}
	cfg := old.cfg
	takeover := func(prior *turn) *turn {
		start := time.Now()
		r.Crash(t)
		cfg.CheckpointRedisURL = r.URL
		next := &turn{Service: testScheduler(t, cfg)}
		h, err := next.store.inspect(ctx, &v1.InspectRequest{TurnId: old.j.Turn, Limit: 8})
		if err != nil || len(h.Commands) != 2 || h.Commands[1].CommandId != cmd.CommandId || h.Epoch != prior.j.Epoch {
			t.Fatal("lost accepted commands", err)
		}
		if !appendInbox(t, next.Service, cmd).Duplicate {
			t.Fatal("redelivered command advanced cursor")
		}
		keys := next.store.keys(old.j.Turn)
		if next.store.db.HGet(ctx, keys[0], "attempt:paid").Val() != "input-digest" || next.store.db.HGet(ctx, keys[0], "dispatch:d").Val() == "" {
			t.Fatal("lost external dispatch reservation")
		}
		for _, key := range keys[:4] {
			if ttl := next.store.db.PTTL(ctx, key).Val(); ttl != -1 {
				t.Fatal("lost active data", ttl)
			}
		}
		deadline, err := next.store.db.ZScore(ctx, keys[1], old.j.Turn).Result()
		if err != nil || int64(deadline) != h.LeaseUntilMs {
			t.Fatal("lost recovery deadline", err)
		}
		// Wait for the actual scheduler lease, without writing a simulated
		// expiry or reassigning the turn manually.
		if remain := time.Until(time.UnixMilli(h.LeaseUntilMs).Add(10 * time.Millisecond)); remain > 0 {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(remain):
			}
		}
		if err = reloadOwner(t, next); err != nil {
			t.Fatal(err)
		}
		if next.j.Epoch != prior.j.Epoch+1 || next.store.workerID == prior.store.workerID || next.partial != nil ||
			next.state.NextIntent != "interrupted" || len(next.input.Recovery.Actions) != 1 || next.input.Recovery.Actions[0].Status != "claimed" ||
			next.store.db.Exists(ctx, part.keys[1]).Val() != 0 {
			t.Fatal("uncertain paid action became replayable or an expired draft returned")
		}
		if err = next.store.update(prior.j, 0); !errors.Is(err, errSuperseded) {
			t.Fatal("old version could overwrite new state", err)
		}
		if err = next.store.reserve(ctx, prior.j, a); !errors.Is(err, errSuperseded) {
			t.Fatal("stale owner could dispatch", err)
		}
		if err = next.sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err = next.checkpoint(running); err != nil {
			t.Fatal(err)
		}
		t.Logf("restart epoch=%d revision=%d commandSeq=%d model=interrupted device=claimed draft=expired oldOwner=fenced elapsed=%s", next.j.Epoch, next.j.RecordRevision, next.j.Seen, time.Since(start))
		return next
	}
	recovered := takeover(old)
	final := takeover(recovered)
	if err := final.seal(ctx); err != nil {
		t.Fatal(err)
	}
	if final.j.Phase != committing || final.j.Seen != 2 {
		t.Fatal("could not seal interrupted work")
	}
}
