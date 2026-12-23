package worker

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// loseReplies fails a scheduler operation a few times, before Redis sees the
// command or after Redis applied it.
type loseReplies struct {
	op      string
	applied bool
	left    atomic.Int32
}

func (f *loseReplies) DialHook(next redis.DialHook) redis.DialHook { return next }
func (f *loseReplies) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (f *loseReplies) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !slices.Contains(cmd.Args(), any(f.op)) || f.left.Load() <= 0 {
			return next(ctx, cmd)
		}
		if f.applied {
			if err := next(ctx, cmd); err != nil {
				return err
			}
		}
		f.left.Add(-1)
		err := errors.New("connection reset")
		cmd.SetErr(err)
		return err
	}
}

// The answer of a finished model request exists only in this process until the
// save succeeds. A new owner would have to report the turn as interrupted.
func TestSaveSurvivesTransientRedisFailure(t *testing.T) {
	for name, applied := range map[string]bool{"not applied": false, "reply lost": true} {
		t.Run(name, func(t *testing.T) {
			tr := localJournal(t)
			tr.j.Attempt, tr.j.AttemptDigest = "paid", "digest"
			if err := tr.checkpoint(dispatched); err != nil {
				t.Fatal(err)
			}
			fault := &loseReplies{op: "save", applied: applied}
			fault.left.Store(2)
			tr.store.db.AddHook(fault)
			revision := tr.j.RecordRevision
			tr.state.Runs = append(tr.state.Runs, &v1.RunRecord{AttemptId: "paid", IterationNo: 1, Response: &v1.ModelMessage{Id: "paid", Role: "assistant", Content: "the answer"}})
			if err := tr.checkpoint(running); err != nil {
				t.Fatal("lost a finished answer:", err)
			}
			if fault.left.Load() > 0 || tr.j.RecordRevision != revision+1 {
				t.Fatal("unexpected revision", revision, tr.j.RecordRevision)
			}
			// The next save continues from the acknowledged revision.
			if err := tr.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			expireOwner(t, tr)
			next, err := tr.store.next(nil)
			if err != nil || next == nil || next.Phase != running {
				t.Fatal("the saved answer is not durable", next, err)
			}
		})
	}
}

func TestSaveStillRejectsAnotherOwner(t *testing.T) {
	tr := localJournal(t)
	expireOwner(t, tr)
	if next, err := tr.store.next(nil); err != nil || next == nil {
		t.Fatal(err)
	}
	if err := tr.checkpoint(running); !errors.Is(err, errSuperseded) {
		t.Fatal("a superseded owner saved", err)
	}
}
