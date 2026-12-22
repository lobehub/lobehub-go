package worker

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// failCommands injects a transport failure for one scheduler operation.
type failCommands struct {
	op     string
	broken atomic.Bool
	failed atomic.Int32
}

func (f *failCommands) DialHook(next redis.DialHook) redis.DialHook { return next }
func (f *failCommands) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (f *failCommands) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if f.broken.Load() && slices.Contains(cmd.Args(), any(f.op)) {
			f.failed.Add(1)
			err := errors.New("connection reset")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

func TestLeaseSurvivesTransientRenewalFailure(t *testing.T) {
	tr := localJournal(t)
	fault := &failCommands{op: "renew"}
	fault.broken.Store(true)
	tr.store.db.AddHook(fault)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.j.leased = time.Now()
	done := make(chan struct{})
	go tr.store.keepLease(ctx, cancel, tr.j, done)
	for end := time.Now().Add(5 * time.Second); fault.failed.Load() < 2 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if ctx.Err() != nil || fault.failed.Load() < 2 {
		t.Fatal("a failed renewal cancelled a turn with most of its lease left")
	}
	fault.broken.Store(false)
	time.Sleep(1500 * time.Millisecond)
	if ctx.Err() != nil {
		t.Fatal("renewal did not recover")
	}
	cancel()
	<-done
}

func TestLeaseStopsBeforeUnrenewedExpiry(t *testing.T) {
	tr := localJournal(t)
	fault := &failCommands{op: "renew"}
	fault.broken.Store(true)
	tr.store.db.AddHook(fault)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.j.leased = time.Now().Add(3500*time.Millisecond - executionLease)
	expires := tr.j.leased.Add(executionLease)
	go tr.store.keepLease(ctx, cancel, tr.j, make(chan struct{}))
	select {
	case <-ctx.Done():
	case <-time.After(6 * time.Second):
		t.Fatal("kept working without a lease")
	}
	if !time.Now().Before(expires) {
		t.Fatal("owner outlived its lease")
	}
}

func TestLeaseStopsImmediatelyWhenSuperseded(t *testing.T) {
	tr := localJournal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.j.leased = time.Now()
	stale := *tr.j
	stale.token = "someone-else"
	started := time.Now()
	go tr.store.keepLease(ctx, cancel, &stale, make(chan struct{}))
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("superseded owner kept running")
	}
	if time.Since(started) > 3*time.Second {
		t.Fatal("superseded owner waited for its old lease")
	}
}
