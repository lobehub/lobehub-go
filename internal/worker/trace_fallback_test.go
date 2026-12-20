package worker

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
)

func bringForward(t *testing.T, c *sharedJournal, op string) (byte, []string) {
	t.Helper()
	ctx := context.Background()
	p := sum([]byte(op))[0] % backupPartitions
	keys := c.backupKeys(p)
	ids, err := c.db.ZRange(ctx, keys[0], 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := c.db.ZAdd(ctx, keys[0], redis.Z{Member: id, Score: 1}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	return p, ids
}
func TestSharedTraceSurvivesLostLocalQueue(t *testing.T) {
	a, b := sharedFixture(t)
	traceSteps(t, a, 1, 4)
	// No local sender has run, and no node reads past steps during takeover.
	c := b.shared
	p, ids := bringForward(t, c, a.j.Operation)
	if len(ids) != 4 {
		t.Fatalf("got %d backups, want 4", len(ids))
	}
	ctx := context.Background()
	keys := c.backupKeys(p)
	n, err := c.db.Get(ctx, keys[1]).Int()
	if err != nil || n <= 0 || n > backupBudget {
		t.Fatal("missing budget")
	}
	importTurn(t, b)
	if b.j.TraceSeq != 4 || b.j.TraceIncomplete {
		t.Fatal("wrong watermark")
	}
	if records, _, _ := queueStats(t, b); records != 0 {
		t.Fatal("foreground read diagnostic history")
	}
	attempts, ok := 0, map[uint64]bool{}
	b.traces = archiveStub{append: func(batch *v1.TraceBatch) error {
		attempts++
		if attempts == 1 {
			return errors.New("retry acknowledgement")
		}
		if batch.Epoch != 1 || len(batch.Steps) != 1 || batch.OperationId != a.j.Operation || ok[batch.Steps[0].Seq] {
			t.Fatal("duplicate or changed immutable record")
		}
		ok[batch.Steps[0].Seq] = true
		return nil
	}}
	if b.recoverOne(ctx, p) {
		t.Fatal("lost acknowledgement discarded")
	}
	bringForward(t, c, a.j.Operation)
	for range 4 {
		if !b.recoverOne(ctx, p) {
			t.Fatal("backup delivery")
		}
	}
	if b.recoverOne(ctx, p) || len(ok) != 4 || attempts != 5 || c.db.Exists(ctx, keys...).Val() != 0 || c.recoveredBackups.Load() != 4 {
		t.Fatal("backlog did not drain")
	}
	for _, id := range ids {
		if c.db.Exists(ctx, backupKey(keys[0], []byte(id))).Val() != 0 {
			t.Fatal("unretired trace")
		}
	}
}
func TestSharedTracePrefersLocalBatchAndBoundsFallback(t *testing.T) {
	for _, mode := range []string{"local", "damaged", "budget", "unavailable", "lost"} {
		t.Run(mode, func(t *testing.T) {
			tr, peer := sharedFixture(t)
			c := tr.shared
			ctx := context.Background()
			p := sum([]byte(tr.j.Operation))[0] % backupPartitions
			keys := c.backupKeys(p)
			defer c.db.Del(ctx, keys...)
			if mode == "budget" {
				c.db.Set(ctx, keys[1], strconv.Itoa(backupBudget), time.Minute)
			}
			if mode == "unavailable" {
				c.db.Set(ctx, keys[0], "malformed", time.Minute)
			}
			traceSteps(t, tr, 1, 3)
			if mode == "budget" || mode == "unavailable" {
				if c.missedBackups.Load() != 1 {
					t.Fatal("unreported fallback gap")
				}
				if n, _, _ := queueStats(t, tr); n != 3 {
					t.Fatal("local loss on mirror outage")
				}
				importTurn(t, peer)
				if peer.j.MissingCheckpoint || peer.j.TraceSeq != 3 {
					t.Fatal("mirror outage stopped execution")
				}
				return
			}
			_, ids := bringForward(t, c, tr.j.Operation)
			if len(ids) != 3 {
				t.Fatal("wrong backlog")
			}
			var seen int
			tr.traces = archiveStub{append: func(b *v1.TraceBatch) error { seen += len(b.Steps); return nil }}
			if mode == "local" {
				if !tr.shipDue(ctx, time.Now().Add(time.Hour)) || seen != 3 {
					t.Fatal("local batch lost")
				}
			} else {
				key := backupKey(keys[0], []byte(ids[0]))
				if mode == "lost" {
					c.db.Del(ctx, key)
				} else {
					c.db.Set(ctx, key, "malformed", time.Minute)
				}
				for range 3 {
					if !tr.recoverOne(ctx, p) {
						t.Fatal("poison record blocked sibling")
					}
				}
				if seen != 2 || c.missedBackups.Load() != 1 {
					t.Fatal("bad backup accepted")
				}
			}
			if tr.recoverOne(ctx, p) || c.db.Exists(ctx, keys...).Val() != 0 {
				t.Fatal("duplicate delivery or leaked capacity")
			}
		})
	}
}
