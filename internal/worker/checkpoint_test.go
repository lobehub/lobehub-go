package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func sharedFixture(t *testing.T) (*turn, *turn) {
	t.Helper()
	endpoint := os.Getenv("LOOP_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set LOOP_TEST_REDIS_URL to test fenced worker handoff")
	}
	cfg := Config{DeploymentID: "test-" + newID(), ServiceToken: newID(), CheckpointRedisURL: endpoint, Concurrency: 4}
	old := localJournal(t)
	attach := func(tr *turn) {
		c, err := openShared(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for epoch := uint64(1); epoch < 4; epoch++ {
				c.db.Del(context.Background(), c.keys(tr.j, epoch)...)
			}
			c.db.Close()
		})
		tr.shared = c
		tr.j.SharedID = cfg.DeploymentID
		tr.input.Plan.LeaseUntilMs = time.Now().Add(time.Minute).UnixMilli()
		tr.input.Plan.TracePolicy = "full"
	}
	attach(old)
	node, err := openJournal(filepath.Join(t.TempDir(), "other"), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.db.Close() })
	w := wake()
	w.Generation = 2
	if err = node.enqueue(w); err != nil {
		t.Fatal(err)
	}
	j, err := node.next(nil)
	if err != nil || j == nil {
		t.Fatal(err)
	}
	j.Operation, j.User, j.Extended, j.Epoch, j.Revision = j.Turn, "user", true, 2, 1
	next := &turn{Service: &Service{store: node}, j: j, input: proto.CloneOf(old.input)}
	next.input.Plan.Generation = 2
	next.input.Epoch = 2
	next.input.LeaseTransfer = &v1.LeaseTransfer{PriorEpoch: 1, PriorGeneration: 1, PriorClaimId: old.j.ClaimID, CheckpointStoreId: cfg.DeploymentID}
	attach(next)
	return old, next
}
func importTurn(t *testing.T, tr *turn) {
	t.Helper()
	if err := tr.importOwner(); err != nil {
		t.Fatal(err)
	}
	if err := tr.restore(); err != nil {
		t.Fatal(err)
	}
}

func TestSharedCheckpointIndependentOwners(t *testing.T) {
	old, next := sharedFixture(t)
	old.j.Attempt = "model-1"
	addLocalRun(old, 16384)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	old.state.Runs[0].ActionIds = []string{"action-1"}
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	old.j.Attempt = "model-2"
	addLocalRun(old, 4096)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	old = reopenLocal(t, old)
	if err := old.repairMirror(); err != nil {
		t.Fatal(err)
	}
	next.input.AcceptedSeq = 2
	next.input.Recovery.Commands = []*v1.Command{{Seq: 2, Kind: "steer", Text: "more", MessageId: "next"}}
	next.input.LeaseTransfer.LastAttemptId = old.j.Attempt
	next.input.Plan.Route.Model = "new-authorized-model"
	importTurn(t, next)
	if next.j.MissingCheckpoint || next.j.TransferEpoch != 1 || next.j.TransferTrace != 2 || next.j.Seen != 2 || next.state.NextIntent != "model" ||
		len(next.state.Runs) != 2 || next.state.Runs[0].IterationNo != 1 || next.state.Runs[1].IterationNo != 2 ||
		len(next.state.Runs[0].ActionIds) != 1 || next.input.Plan.Route.Model != "new-authorized-model" ||
		len(next.state.Pending) != 1 || next.state.Pending[0].Content != "more" {
		t.Fatal("invalid import")
	}
	if err := old.checkpoint(running); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("superseded owner wrote: %v", err)
	}
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	fresh := reopenLocal(t, next)
	if err := fresh.repairMirror(); err != nil {
		t.Fatal(err)
	}
	if fresh.j.TransferEpoch != 1 || len(fresh.state.Pending) != 1 || fresh.input.LeaseTransfer != nil {
		t.Fatal("lost pending receipt or applied commands twice")
	}
}
func TestSharedCheckpointFailClosed(t *testing.T) {
	for _, tc := range []string{"redis empty", "truncated iteration record", "changed index", "forged head", "wrong user", "wrong epoch", "newer durable attempt", "unconfirmed model", "wrong claim", "stale history", "wrong deployment", "invalid receipt key", "two versions of one iteration"} {
		t.Run(tc, func(t *testing.T) {
			old, next := sharedFixture(t)
			old.j.Attempt = "model-1"
			addLocalRun(old, 4096)
			phase := running
			if tc == "unconfirmed model" {
				phase = dispatched
			}
			if err := old.checkpoint(phase); err != nil {
				t.Fatal(err)
			}
			k := old.shared.keys(old.j, 1)[1]
			db, ctx := old.shared.db, context.Background()
			next.input.LeaseTransfer.LastAttemptId = "model-1"
			switch tc {
			case "redis empty":
				db.Del(ctx, k)
			case "truncated iteration record":
				db.HDel(ctx, k, string(partID('r', 0)))
			case "changed index":
				db.HSet(ctx, k, "revision", 15)
			case "forged head":
				db.HSet(ctx, k, "head", strings.Repeat("x", 120))
			case "wrong user":
				next.input.UserId = "intruder"
			case "wrong claim":
				next.input.LeaseTransfer.PriorClaimId = "not-me"
			case "stale history":
				next.j.Revision++
				next.input.HistoryRev++
			case "wrong epoch":
				next.input.LeaseTransfer.PriorEpoch = 2
			case "wrong deployment":
				next.input.LeaseTransfer.CheckpointStoreId = "other"
			case "invalid receipt key":
				next.shared.signingKey = []byte(newID())
			case "newer durable attempt":
				next.input.LeaseTransfer.LastAttemptId = "model-2"
			case "two versions of one iteration":
				raw, err := db.HGet(ctx, k, string(partID('r', 0))).Bytes()
				if err != nil {
					t.Fatal(err)
				}
				old.state.Runs[0].ActionIds = []string{"changed"}
				if err = old.checkpoint(phase); err != nil {
					t.Fatal(err)
				}
				db.HSet(ctx, k, string(partID('r', 0)), raw)
			}
			if tc == "wrong epoch" || tc == "wrong deployment" {
				if connect.CodeOf(next.importOwner()) != connect.CodeFailedPrecondition {
					t.Fatal("invalid transfer accepted")
				}
				return
			}
			importTurn(t, next)
			if next.state.NextIntent != "interrupted" {
				t.Fatal("uncertain effect replayed")
			}
			ambiguous := tc == "unconfirmed model" || tc == "newer durable attempt"
			if next.j.MissingCheckpoint == ambiguous || !ambiguous && len(next.state.Runs) != 0 {
				t.Fatal("business and integrity errors conflated")
			}
			if err := next.seal(ctx); err != nil {
				t.Fatal(err)
			}
			commit := new(v1.CommitRequest)
			if proto.Unmarshal(next.j.Commit, commit) != nil || commit.GetResult().GetFinishReason() != "interrupted" {
				t.Fatal("bad interruption")
			}
		})
	}
}

func TestSharedCheckpointRejectsClockExpiryAndRecoversUnavailableMirror(t *testing.T) {
	tr, next := sharedFixture(t)
	tr.input.Plan.LeaseUntilMs = time.Now().Add(-time.Second).UnixMilli()
	if err := tr.checkpoint(dispatched); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("expired owner wrote: %v", err)
	}
	tr.input.Plan.LeaseUntilMs = time.Now().Add(time.Minute).UnixMilli()
	tr.ctx = func() context.Context { ctx, cancel := context.WithCancel(context.Background()); cancel(); return ctx }()
	if err := tr.checkpoint(dispatched); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("unexpected error %v", err)
	}
	tr = reopenLocal(t, tr)
	if err := tr.repairMirror(); err != nil {
		t.Fatal(err)
	}
	if err := tr.repairMirror(); err != nil {
		t.Fatal(err)
	}
	importTurn(t, next)
	if next.j.MissingCheckpoint || next.state.NextIntent != "interrupted" {
		t.Fatal("unconfirmed provider call was not fenced")
	}
}

func TestFencedTransportLossAfterCompletedRun(t *testing.T) {
	for _, tc := range []string{"before-host", "admitted", "unproven", "unrelated", "wrong-claim", "no-intent"} {
		t.Run(tc, func(t *testing.T) {
			old, next := sharedFixture(t)
			old.j.Attempt = "model-1"
			addLocalRun(old, 256)
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			old.state.Pending = []*v1.ModelMessage{{Role: "user", Content: "continue"}}
			old.state.DispatchSeq++
			old.j.Attempt = "attempt-" + old.j.ClaimID + "-2"
			next.input.LeaseTransfer.LastAttemptId = "model-1"
			switch tc {
			case "admitted":
				next.input.LeaseTransfer.LastAttemptId = old.j.Attempt
			case "unproven":
				next.input.LeaseTransfer.LastAttemptId = ""
			case "unrelated":
				next.input.LeaseTransfer.LastAttemptId = "different"
			case "wrong-claim":
				old.j.Attempt = "attempt-other-2"
			case "no-intent":
				old.state.NextIntent = "stopped"
			}
			if err := old.checkpoint(dispatched); err != nil {
				t.Fatal(err)
			}
			importTurn(t, next)
			if tc != "before-host" {
				if next.state.NextIntent != "interrupted" {
					t.Fatal("ambiguous attempt resumed")
				}
				return
			}
			if next.j.MissingCheckpoint || next.j.Attempt != "model-1" || next.state.NextIntent != "model" || len(next.state.Runs) != 1 ||
				len(next.state.Pending) != 1 || next.state.Pending[0].Content != "continue" || next.state.DispatchSeq != 2 {
				t.Fatal("unaccepted dispatch did not preserve the completed iteration and pending input")
			}
			if err := next.checkpoint(running); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSharedConfiguration(t *testing.T) {
	if c, err := openShared(Config{DeploymentID: "foo"}); err != nil || c != nil {
		t.Fatal("not opt-in")
	}
	for _, v := range []Config{{CheckpointRedisURL: "redis://localhost"}, {CheckpointRedisURL: "redis://private:super-secret@example.invalid", DeploymentID: "foo"}, {CheckpointRedisURL: "https://localhost", DeploymentID: "x"}, {CheckpointRedisURL: "redis://localhost?query=super-secret", DeploymentID: "foo"}} {
		if c, err := openShared(v); err == nil || c != nil || strings.Contains(err.Error(), "super-secret") {
			t.Fatal("invalid endpoint accepted or leaked")
		}
	}
}
func TestLocalCheckpointCannotBecomeSharedSilently(t *testing.T) {
	tr := localJournal(t)
	tr.j.SharedID = "expected"
	if err := tr.checkpoint(running); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("missing shared store accepted")
	}
}

func TestSharedOwnerReceivesPeerHints(t *testing.T) {
	a, b := sharedFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.stop = make(chan struct{})
	key := string(a.j.key())
	notify := make(chan struct{}, 1)
	a.signals.Store(key, notify)
	a.wg.Add(1)
	go a.listenHints(ctx)
	defer func() { close(a.stop); a.wg.Wait() }()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			b.wakeOwner(ctx, key, "command", 7)
		case <-notify:
			if a.store.target(a.j) != 7 {
				t.Fatal("hint did not advance the inbox target")
			}
			a.remoteTarget(a.j.key(), 2)
			if a.store.target(a.j) != 7 {
				t.Fatal("target regressed")
			}
			if v, _ := b.store.next(nil); v == nil || v.Generation != 2 {
				t.Fatal("peer claimed owner's turn")
			}
			return
		case <-deadline.C:
			t.Fatal("peer command was not routed to the running owner")
		}
	}
}
