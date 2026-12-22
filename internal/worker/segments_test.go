package worker

import (
	"errors"
	"fmt"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/testredis"
	"github.com/redis/go-redis/v9"
	"strings"
	"testing"
	"time"
)

func testScheduler(t testing.TB, cfg Config) *Service {
	t.Helper()
	if cfg.DeploymentID == "" {
		cfg.DeploymentID = newID()
	}
	if cfg.CheckpointRedisURL == "" {
		cfg.CheckpointRedisURL = testredis.URL(t)
	}
	if cfg.ServiceToken == "" {
		cfg.ServiceToken = newID()
	}
	if cfg.QueueLimit == 0 {
		cfg.QueueLimit = 4096
	}
	shared, err := openShared(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{cfg: cfg, shared: shared, store: openJournal(shared, cfg.QueueLimit), notify: make(chan struct{}, 1), stop: make(chan struct{})}
	s.store.service = s
	s.ready.Store(true)
	t.Cleanup(func() { _ = s.store.db.Close() })
	return s
}

func localJournal(t testing.TB) *turn { t.Helper(); return journalAt(t, 1) }

func journalAt(t testing.TB, generation uint64) *turn {
	t.Helper()
	s := testScheduler(t, Config{})
	q := wake()
	q.Generation = generation
	plan := dispatchPlan()
	plan.Generation = generation
	if err := s.store.start(t.Context(), q, plan, "input"); err != nil {
		t.Fatal(err)
	}
	j, err := s.store.next(nil)
	if err != nil || j == nil {
		t.Fatal("missing ready job", err)
	}
	j.Operation, j.User, j.Extended, j.Epoch, j.Revision = j.Turn, "user", true, 1, 1
	input := &v1.AcquireResponse{TurnId: j.Turn, OperationId: j.Turn, HistoryRev: 1, Epoch: 1, UserId: "user", UserMessageId: "u", AssistantMessageId: "a", AcceptedSeq: 1, Plan: &v1.Plan{Generation: 1, Route: &v1.Route{Model: "m", Provider: "p", RouteRef: "p/m"}, Versions: &v1.Versions{Route: 1}, Budget: &v1.Budget{MaxRuns: 1024}, CauseId: "cause"}, Messages: []*v1.ModelMessage{{Id: "u", Role: "user", Content: strings.Repeat("long history", 4096)}}}

	input.Plan.Generation = generation
	j.SharedID = s.storeID()
	tr := &turn{Service: s, j: j, input: input, renewBy: time.Now().Add(renewInterval)}
	if err := tr.restore(); err != nil {
		t.Fatal(err)
	}
	return tr
}

// Simulate termination without release. Only the two keys for this
// fixture's random deployment are changed; the next claim must fence it.
func expireOwner(t testing.TB, tr *turn) {
	t.Helper()
	ctx := t.Context()
	k := tr.store.keys(tr.j.Turn)
	if err := tr.store.db.HSet(ctx, k[0], "leaseUntilMs", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := tr.store.db.ZAdd(ctx, k[1], redis.Z{Member: tr.j.Turn, Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
}

func reloadOwner(t testing.TB, tr *turn) error {
	t.Helper()
	j, err := tr.store.next(nil)
	if err != nil {
		return err
	}
	if j == nil {
		return errors.New("missing recovered job")
	}
	tr.j = j
	if err = tr.reload(); err != nil {
		return err
	}
	if j.Phase == dispatched {
		tr.restoreDraft(tr.state, j.priorEpoch, j.RecordRevision, j.Attempt)
		j.TraceIncomplete = true
		tr.state.NextIntent = "interrupted"
	}
	tr.renewBy = time.Now().Add(renewInterval)
	return tr.restore()
}

func reopenLocal(t testing.TB, tr *turn) *turn {
	t.Helper()
	expireOwner(t, tr)
	next := &turn{Service: tr.Service}
	if err := reloadOwner(t, next); err != nil {
		t.Fatal(err)
	}
	return next
}

func sharedFixture(t *testing.T) (*turn, *turn) {
	t.Helper()
	old := localJournal(t)
	p := old.input.Plan
	p.TracePolicy = "full"
	p.TracePrefix = traceRoot(old.j.Workspace, old.j.User, old.j.Operation)
	p.TraceExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	next := &turn{Service: testScheduler(t, old.cfg)}
	for _, svc := range []*Service{old.Service, next.Service} {
		svc.diagnostics = newDiagnostics(svc, nil)
		svc.diagnostics.enabled.Store(true)
	}
	old.bindTrace(old.j, p)
	return old, next
}
func importTurn(t *testing.T, tr *turn) {
	t.Helper()
	expireOwner(t, &turn{Service: tr.Service, j: &job{Turn: wake().TurnId}})
	if err := reloadOwner(t, tr); err != nil {
		t.Fatal(err)
	}
}
func addLocalRun(tr *turn, size int) {
	i := len(tr.state.Runs) + 1
	id := fmt.Sprintf("model-%d", i)
	tr.state.DispatchSeq++
	tr.state.Runs = append(tr.state.Runs, &v1.RunRecord{IterationNo: uint32(i), Inputs: tr.state.Pending, AttemptId: id, Response: &v1.ModelMessage{Id: id, Role: "assistant", Content: strings.Repeat("x", size)}})
	tr.state.Pending = nil
	tr.j.TraceSeq++
	tr.j.ViewSeq += 3
}

func TestIncrementalCheckpointFencesPriorOwner(t *testing.T) {
	old, next := sharedFixture(t)
	for range 20 {
		addLocalRun(old, 4096)
		if err := old.checkpoint(running); err != nil {
			t.Fatal(err)
		}
	}
	importTurn(t, next)
	if next.j.Epoch != old.j.Epoch+1 || next.j.ClaimID == old.j.ClaimID || len(next.state.Runs) != 20 || next.j.RecordRevision != 20 {
		t.Fatal("invalid owner transfer")
	}
	if err := old.checkpoint(running); !errors.Is(err, errSuperseded) {
		t.Fatal("old owner saved work", err)
	}
	if err := old.store.retry(old.j, time.Second); !errors.Is(err, errSuperseded) {
		t.Fatal("old owner delayed recovery", err)
	}
	if err := old.store.remove(old.j, ""); !errors.Is(err, errSuperseded) {
		t.Fatal("old owner deleted active job", err)
	}
	addLocalRun(next, 128)
	changes, err := next.changes()
	if err != nil || len(changes.parts) != 2 {
		t.Fatal("prefix was not reused", err)
	}
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	next = reopenLocal(t, next)
	if len(next.state.Runs) != 21 || len(next.state.Runs[20].Response.Content) != 128 {
		t.Fatal("new iteration not durable")
	}
}

func TestSegmentCorruptionStopsRecovery(t *testing.T) {
	for _, field := range []string{"head", string(partID('r', 0)), string(partID('b', 0)), string(partID('d', 0))} {
		old, next := sharedFixture(t)
		addLocalRun(old, 128)
		if err := old.checkpoint(running); err != nil {
			t.Fatal(err)
		}
		if err := old.store.db.HSet(t.Context(), old.store.keys(old.j.Turn)[2], field, "corrupt").Err(); err != nil {
			t.Fatal(err)
		}
		expireOwner(t, old)
		if err := reloadOwner(t, next); !errors.Is(err, errCorrupt) {
			t.Fatal("continued from corrupt owner", err)
		}
	}
}
