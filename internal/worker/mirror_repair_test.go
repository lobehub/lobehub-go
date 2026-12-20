package worker

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
)

func TestSharedHealthyOwnerRepairsMissingMirror(t *testing.T) {
	for _, name := range []string{"missing", "older", "missing part", "expired", "new owner", "changed owner"} {
		t.Run(name, func(t *testing.T) {
			old, peer := sharedFixture(t)
			ctx := context.Background()
			db := old.shared.db
			k := old.shared.keys(old.j, 1)
			old.j.Attempt = "model-1"
			addLocalRun(old, 256)
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			snapshot, err := db.HGetAll(ctx, k[1]).Result()
			if err != nil {
				t.Fatal(err)
			}
			old.j.Attempt = "model-2"
			addLocalRun(old, 512)
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "missing":
				db.Del(ctx, k...)
			case "older":
				db.Del(ctx, k[1])
				if err := db.HSet(ctx, k[1], snapshot).Err(); err != nil {
					t.Fatal(err)
				}
			case "missing part":
				db.HDel(ctx, k[1], string(partID('r', 0)))
			case "expired":
				db.Del(ctx, k...)
				old.input.Plan.LeaseUntilMs = time.Now().Add(-time.Second).UnixMilli()
			case "new owner":
				importTurn(t, peer)
				db.Del(ctx, k[1])
			case "changed owner":
				db.Set(ctx, k[0], "00000000000000000001:other", time.Minute)
				db.Del(ctx, k[1])
			}
			old.j.Attempt = "model-3"
			addLocalRun(old, 1024)
			err = old.checkpoint(running)
			if name == "new owner" || name == "expired" || name == "changed owner" {
				if connect.CodeOf(err) != connect.CodeFailedPrecondition || db.Exists(ctx, k[1]).Val() != 0 {
					t.Fatal("resurrected a fenced claim", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if old.shared.repaired.Load() != 1 {
				t.Fatal("expected exactly one gap repair")
			}
			peer.input.LeaseTransfer.LastAttemptId = old.j.Attempt
			importTurn(t, peer)
			if peer.j.MissingCheckpoint || len(peer.state.Runs) != 3 || len(peer.state.Runs[2].Response.Content) != 1024 || peer.j.TraceSeq != 3 || peer.state.NextIntent != "model" {
				t.Fatal("lost healthy owner state")
			}
			if records, _, _ := queueStats(t, peer); records != 0 {
				t.Fatal("reloaded diagnostic history")
			}
		})
	}
}

func TestSharedLaterLostAttemptRemainsIncomplete(t *testing.T) {
	for _, advanced := range []bool{false, true} {
		old, peer := sharedFixture(t)
		addLocalRun(old, 256)
		old.j.Attempt = "model-1"
		if err := old.checkpoint(running); err != nil {
			t.Fatal(err)
		}
		if advanced {
			old.j.Attempt = "model-2"
			if err := old.checkpoint(dispatched); err != nil {
				t.Fatal(err)
			}
		}
		peer.input.LeaseTransfer.LastAttemptId = "model-2"
		importTurn(t, peer)
		if peer.j.MissingCheckpoint || !peer.j.TraceIncomplete || peer.state.NextIntent != "interrupted" || peer.j.TraceSeq != 1 || len(peer.state.Runs) != 1 {
			t.Fatal("lost attempt was masked by earlier complete steps", advanced)
		}
	}
}
