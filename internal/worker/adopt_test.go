package worker

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Redis 7 is the integration fixture. A store without COPY still works
// through the same verified fallback as a source evicted after the read.
func TestSharedAdoption(t *testing.T) {
	for _, mode := range []string{"normal", "lost destination", "source evicted", "stale source", "changed prefix", "extra step", "expired", "newer owner"} {
		t.Run(mode, func(t *testing.T) {
			old, next := sharedFixture(t)
			old.j.Attempt = "model-1"
			addLocalRun(old, 128<<10)
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			src := old.shared.keys(old.j, 1)[1]
			before, err := old.shared.db.HGet(ctx, src, "head").Result()
			if err != nil {
				t.Fatal(err)
			}
			next.input.LeaseTransfer.LastAttemptId = old.j.Attempt
			importTurn(t, next)
			if next.inherited == nil {
				t.Fatal("verified prefix missing")
			}
			third := func() *turn {
				worker := journalAt(t, 3)
				worker.shared = old.shared
				worker.j.SharedID = old.j.SharedID
				worker.input.Plan.LeaseUntilMs = time.Now().Add(time.Minute).UnixMilli()
				worker.input.Plan.TracePolicy = "full"
				worker.state = nil
				worker.input.LeaseTransfer = &v1.LeaseTransfer{PriorEpoch: 1, PriorGeneration: 1, PriorClaimId: old.j.ClaimID, CheckpointStoreId: old.j.SharedID, LastAttemptId: old.j.Attempt}
				importTurn(t, worker)
				if worker.j.MissingCheckpoint || len(worker.state.Runs) != 1 {
					t.Fatal("lost original source before receipt")
				}
				return worker
			}
			switch mode {
			case "source evicted":
				old.shared.db.Del(ctx, src)
			case "stale source":
				old.shared.db.HSet(ctx, src, "head", "stale")
			case "changed prefix":
				next.state.Runs[0].ActionIds = []string{"action"}
			case "extra step":
				next.j.Attempt = "model-2"
				addLocalRun(next, 256)
			case "expired":
				next.input.Plan.LeaseUntilMs = time.Now().Add(-time.Second).UnixMilli()
			case "newer owner":
				third()
			}
			err = next.checkpoint(running)
			dst := old.shared.keys(old.j, 2)[1]
			if mode == "expired" || mode == "newer owner" {
				if connect.CodeOf(err) != connect.CodeFailedPrecondition || old.shared.db.Exists(ctx, dst).Val() > 0 {
					t.Fatal("stale takeover wrote", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "lost destination" {
				third()
			}
			if mode == "source evicted" || mode == "stale source" {
				if next.shared.repaired.Load() != 1 {
					t.Fatal("did not repair after an intervening deletion")
				}
			} else {
				if old.shared.db.HGet(ctx, src, "head").Val() != before {
					t.Fatal("source was overwritten")
				}
				if mode != "changed prefix" && next.shared.adopted.Load() != 1 {
					t.Fatal("did not reuse verified prefix")
				}
			}
			if mode == "changed prefix" && next.shared.adopted.Load() != 0 {
				t.Fatal("reused changed records")
			}
			fields, err := old.shared.db.HGetAll(ctx, dst).Result()
			if err != nil || len(fields) != 3+len(next.state.Runs) {
				t.Fatal("inconsistent destination", err)
			}
			for i, r := range next.state.Runs {
				var recovered v1.RunRecord
				if _, err := decodeSharedPart(fields, 'r', i, &recovered); err != nil || recovered.AttemptId != r.AttemptId || recovered.Response.Content != r.Response.Content || len(recovered.ActionIds) != len(r.ActionIds) {
					t.Fatal("incorrect destination record", i)
				}
			}
		})
	}
}
