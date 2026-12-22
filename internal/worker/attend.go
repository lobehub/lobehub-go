package worker

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
)

const (
	attendRetry    = 5 * time.Second
	attendRetryMax = 30 * time.Second
)

// attendant performs the turn's housekeeping while an answer is streaming.
// Generation ends only on a confirmed stop, revocation or lost ownership. Any
// fault that can pass is retried on its own schedule while the answer goes on;
// the next boundary checks everything again before an external effect.
type attendant struct {
	*turn
	timer    *time.Timer
	faults   int
	unmarked bool // the provider answered but Redis has not recorded it
}

func (t *turn) attend() *attendant {
	return &attendant{turn: t, timer: time.NewTimer(t.nextRenewal())}
}

func (a *attendant) schedule(failed bool) {
	if !failed {
		a.faults = 0
		a.timer.Reset(a.nextRenewal())
		return
	}
	delay := min(attendRetry<<min(a.faults, 3), attendRetryMax, a.renewEvery())
	a.faults++
	a.timer.Reset(delay)
}

// mark records that the provider answered. It is evidence for a takeover, so
// losing Redis for a moment must not discard the answer it describes.
func (a *attendant) mark(ctx context.Context) bool {
	if a.store == nil || a.store.db == nil || a.j.token == "" {
		return true
	}
	_, err := a.store.execute(ctx, a.j.Turn, "first", a.j.token, a.j.Epoch, a.j.Attempt, a.j.AttemptDigest)
	a.unmarked = err != nil
	if err != nil && !fatal(err) {
		a.schedule(true)
		return true
	}
	return err == nil
}

// refresh applies accepted commands, renews host authorization when it is due
// and starts tools approved meanwhile. It reports whether to keep generating.
func (a *attendant) refresh(ctx, parent context.Context) bool {
	if a.unmarked && !a.mark(ctx) {
		return false
	}
	if err := a.sync(ctx); err != nil {
		if fatal(err) {
			return false
		}
		a.schedule(true)
		return true
	}
	if a.state.NextIntent == "stopped" {
		return false
	}
	err := a.startApproved(parent)
	if err == nil || errors.Is(err, errInboxAhead) {
		a.schedule(a.unmarked)
		return a.state.NextIntent != "stopped"
	}
	if !fatal(err) {
		a.schedule(true)
		return true
	}
	if errors.Is(err, errSuperseded) || errors.Is(err, errCorrupt) {
		return false
	}
	// The host refused this action. Ask it whether the turn itself lost its
	// authority; otherwise the refusal is settled at the next boundary.
	a.j.Reconcile = true
	if err = a.sync(ctx); err != nil && fatal(err) {
		return false
	}
	a.schedule(err != nil)
	return a.state.NextIntent != "stopped"
}

// fatal reports a confirmed end of this execution's authority or state.
func fatal(err error) bool {
	return errors.Is(err, errSuperseded) || errors.Is(err, errCorrupt) || definitive(connect.CodeOf(err))
}
