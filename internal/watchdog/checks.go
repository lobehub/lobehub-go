package watchdog

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/fleet"
	"github.com/lobehub/lobehub-go/internal/ledger"
	"github.com/lobehub/lobehub-go/internal/store"
	"github.com/lobehub/lobehub-go/internal/trace"
)

var builtin = []Check{
	{Name: "workers", Run: checkWorkers},
	{Name: "turns", Run: checkTurns},
	{Name: "queue", Run: checkQueue},
	{Name: "events", Every: 10 * time.Second, Run: checkEvents},
	{Name: "running", Every: time.Minute, Run: checkRecords("running")},
	{Name: "waiting", Every: 5 * time.Minute, Run: checkRecords("waiting_for_human", "waiting_for_async_tool", "waiting_for_client")},
}

// Traces looks after recordings of turns that ended.
func Traces(db *redis.Client, deployment string) Check {
	return Check{Name: "traces", Every: time.Minute, Run: func(ctx context.Context, w *Watchdog) error {
		found, err := trace.Check(ctx, db, deployment)
		if err != nil {
			return err
		}
		w.Gauge("traces_waiting", float64(found.Waiting))
		w.Gauge("traces_overdue", float64(found.Overdue))
		w.Count("traces_requeued_total", float64(found.Closed+found.Requeued))
		if found.Overdue > 0 {
			w.Raise(ctx, "overdue", "finished traces are not written", "traces", found.Overdue, "oldest", found.Oldest.Round(time.Second))
		}
		return nil
	}}
}

const (
	// unclaimed is how long a turn or the deployment may be without a worker
	// before somebody should know.
	unclaimed = 30 * time.Second
	// turnPage turns of each partition are looked at in a second.
	turnPage = 64
	// mostTries is how often the host may refuse an event. The last tries are a
	// minute apart.
	mostTries = 8
	// settled is how old a record is before its execution state is expected.
	settled    = time.Minute
	recordPage = 500
)

// checkWorkers raises an alert only after a while: the watchdog may have
// started before the workers.
func checkWorkers(ctx context.Context, w *Watchdog) error {
	workers, err := w.Ledger.Workers(ctx)
	if err != nil {
		return err
	}
	var ready, draining, lost, free int
	for _, worker := range workers {
		switch {
		case !worker.Alive:
			lost++
		case worker.State == fleet.Ready:
			ready++
			free += worker.Free
		default:
			draining++
		}
	}
	w.Gauge("workers_ready", float64(ready))
	w.Gauge("workers_draining", float64(draining))
	w.Gauge("workers_lost", float64(lost))
	w.Gauge("slots_free", float64(free))
	switch {
	case ready > 0:
		w.alone = time.Time{}
	case w.alone.IsZero():
		w.alone = time.Now()
	case time.Since(w.alone) >= w.patience:
		w.Raise(ctx, "no-worker", "no worker accepts turns", "draining", draining, "lost", lost)
	}
	return nil
}

// checkTurns walks all unfinished turns, a page per partition and second. It
// puts lost ones back into the queue and ends those that keep losing their
// worker. Workers do the latter too, unless there is none.
func checkTurns(ctx context.Context, w *Watchdog) error {
	c := ctx.Value(current{}).(*runner)
	var failures []error
	for partition := range durable.Partitions {
		page, next, err := w.Ledger.Check(ctx, partition, c.cursor[partition], turnPage)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		c.cursor[partition] = next
		for _, turn := range page {
			if turn.Repaired {
				w.Count("requeued_turns_total", 1)
				w.Log.Warn("watchdog put a turn back into the queue", "turn", turn.Turn)
			}
			if turn.Crashes < ledger.MaxCrashes {
				continue
			}
			w.Raise(ctx, "crash-loop:"+turn.Turn, "a turn keeps losing its worker", "turn", turn.Turn, "crashes", turn.Crashes)
			if !turn.Free {
				continue
			}
			ended, err := w.Engine.Abandon(ctx, turn.Turn)
			if ended {
				w.Count("abandoned_turns_total", 1)
			}
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func checkQueue(ctx context.Context, w *Watchdog) error {
	count, oldest, err := w.Ledger.Overdue(ctx, w.patience)
	if err != nil {
		return err
	}
	w.Gauge("unclaimed_turns", float64(count))
	w.Gauge("oldest_wait_seconds", oldest.Seconds())
	if count > 0 {
		w.Raise(ctx, "unclaimed", "turns wait for a worker", "turns", count, "oldest_seconds", int(oldest.Seconds()))
	}
	return nil
}

// checkEvents finds turns whose host does not hear what became of them.
func checkEvents(ctx context.Context, w *Watchdog) error {
	turns, err := w.Ledger.Refused(ctx, mostTries, 1000)
	if err != nil {
		return err
	}
	w.Gauge("undelivered_turns", float64(len(turns)))
	if len(turns) > 0 {
		w.Raise(ctx, "undelivered", "the host does not take events", "turns", len(turns), "example", turns[0])
	}
	return nil
}

// checkRecords compares the database with the execution state. A turn that no
// worker ever had is started again by LobeHub, which has what a start needs. One
// that lost its state cannot go on, and nobody else would end it.
func checkRecords(statuses ...string) func(context.Context, *Watchdog) error {
	return func(ctx context.Context, w *Watchdog) error {
		before, unstarted, example := time.Now().Add(-settled), 0, ""
		var failures []error
		for _, status := range statuses {
			after := store.Unfinished{}
			for {
				page, err := w.Store.Unfinished(ctx, status, before, after, recordPage)
				if err != nil {
					return err
				}
				if len(page) == 0 {
					break
				}
				after = page[len(page)-1]
				ids, epochs := make([]string, len(page)), map[string]int64{}
				for i, turn := range page {
					ids[i], epochs[turn.ID] = turn.ID, turn.Epoch
				}
				missing, err := w.Ledger.Missing(ctx, ids)
				if err != nil {
					return err
				}
				for _, id := range missing {
					if epochs[id] == 0 {
						unstarted++
						example = id
						continue
					}
					// It reads the record again: the turn may just have ended.
					lost, err := w.Engine.Lost(ctx, id)
					if err == nil && lost {
						w.Count("lost_turns_total", 1)
						w.Raise(ctx, "lost:"+id, "a turn has no execution state and is ended", "turn", id, "status", status)
						_, err = w.Engine.Abandon(ctx, id)
					}
					failures = append(failures, err)
				}
			}
		}
		w.Gauge("unstarted_turns_"+statuses[0], float64(unstarted))
		if unstarted > 0 {
			w.Raise(ctx, "unstarted", "turns were recorded and not started", "turns", unstarted, "example", example)
		}
		return errors.Join(failures...)
	}
}
