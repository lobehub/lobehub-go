package execution

import (
	"crypto/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/testredis"
	"github.com/redis/go-redis/v9"
)

func fixture(t *testing.T) *Store {
	t.Helper()
	deployment := rand.Text()
	db, err := durable.Open(testredis.URL(t), deployment, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &Store{db, deployment}
}

func TestAtomicEvidence(t *testing.T) {
	s := fixture(t)
	ctx := t.Context()
	const turn = "turn-rec"
	key := durable.TurnKey(s.Deployment, turn)
	if err := s.DB.HSet(ctx, key, "phase", "running", "epoch", 4, "leaseUntilMs", time.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	write := func(epoch uint64, records ...*v1.ExecutionRecord) (*v1.ExecutionPage, error) {
		r, err := s.Mutate(ctx, connect.NewRequest(&v1.ExecutionMutation{TurnId: turn, Epoch: epoch, Records: records}))
		if err != nil {
			return nil, err
		}
		return r.Msg, nil
	}
	item := func(id string, version uint64) *v1.ExecutionRecord {
		return &v1.ExecutionRecord{Collection: "tool", Id: id, Data: []byte("abc:\x00测试"), Version: version}
	}
	for _, epoch := range []uint64{0, 3, 5} {
		if _, err := write(epoch, item("a", 0)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("epoch %d: %v", epoch, err)
		}
	}
	batch, err := write(4, item("b", 0), item("a", 0))
	if err != nil || len(batch.Items) != 2 || batch.Items[0].WrittenAtMs == 0 {
		t.Fatalf("batch: %v %v", batch, err)
	}
	v := batch.Items[0].Version
	if _, err := write(4, item("c", 0), item("b", 0)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("collision: %v", err)
	}
	page := func(cursor string) *v1.ExecutionPage {
		r, err := s.Read(ctx, connect.NewRequest(&v1.ExecutionRead{TurnId: turn, Collection: "tool", Limit: 1, Cursor: cursor}))
		if err != nil {
			t.Fatal(err)
		}
		return r.Msg
	}
	p := page("")
	if len(p.Items) != 1 || p.Items[0].Id != "a" || p.Cursor != "a" {
		t.Fatal(p)
	}
	p = page(p.Cursor)
	if len(p.Items) != 1 || p.Items[0].Version != v || string(p.Items[0].Data) != "abc:\x00测试" || p.Cursor != "" {
		t.Fatal(p)
	}
	if _, err := write(4, &v1.ExecutionRecord{Collection: "tool", Id: "b", Version: v, Remove: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := write(4, item("b", 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := write(4, item("b", v)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("stale CAS after recreate")
	}
	if err := s.DB.HSet(ctx, key, "leaseUntilMs", 1).Err(); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"claim", "running", "dispatched"} {
		if err := s.DB.HSet(ctx, key, "phase", phase).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := write(4, item("d", 0)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("expired lease while %s: %v", phase, err)
		}
	}
}

func TestClaimReclaimCommitAndRetire(t *testing.T) {
	s := fixture(t)
	ctx := t.Context()
	const turn = "turn-schedule"
	key := durable.TurnKey(s.Deployment, turn)
	if err := s.DB.HSet(ctx, key, "phase", "committing", "epoch", 12).Err(); err != nil {
		t.Fatal(err)
	}
	task := &v1.ScheduleRequest{TurnId: turn, Id: "settle:42", Queue: "settlement", Payload: []byte("bill"), AfterCommit: true}
	for _, fresh := range []bool{true, false} {
		got, err := s.Schedule(ctx, connect.NewRequest(task))
		if err != nil || got.Msg.Accepted != fresh {
			t.Fatalf("schedule: %v %v", got, err)
		}
	}
	dueTasks := func(lease uint32) []*v1.ScheduleRequest {
		got, err := s.Due(ctx, connect.NewRequest(&v1.DueRequest{Queue: task.Queue, LeaseMs: lease, TurnId: turn, Id: task.Id}))
		if err != nil {
			t.Error(err)
			return nil
		}
		return got.Msg.Items
	}
	if len(dueTasks(1)) != 0 {
		t.Fatal("commit not yet confirmed")
	}
	if err := s.DB.HSet(ctx, key, "phase", "done").Err(); err != nil {
		t.Fatal(err)
	}
	// Bring forward the host's next check without relying on wall clock sleeps.
	keys := s.eventKeys(turn, task.Queue, task.Id)
	expire := func() {
		if err := s.DB.ZAddXX(ctx, keys[0], redis.Z{Member: keys[1], Score: 0}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	expire()
	first := dueTasks(60000)
	if len(first) != 1 || first[0].Lease == "" {
		t.Fatal(first)
	}
	if len(dueTasks(1)) != 0 {
		t.Fatal("duplicate")
	}
	expire()
	var claimed atomic.Int32
	var holder atomic.Value
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			for _, e := range dueTasks(60000) {
				claimed.Add(1)
				holder.Store(e.Lease)
			}
		})
	}
	wg.Wait()
	if claimed.Load() != 1 {
		t.Fatal(claimed.Load())
	}
	cancel := func(lease string) bool {
		result, err := s.Cancel(ctx, connect.NewRequest(&v1.CancelRequest{TurnId: turn, Queue: task.Queue, Id: task.Id, Lease: lease}))
		if err != nil {
			t.Fatal(err)
		}
		return result.Msg.Accepted
	}
	if cancel(first[0].Lease) || cancel("") {
		t.Fatal("late receipt removed a new claim")
	}
	if _, err := s.Schedule(ctx, connect.NewRequest(first[0])); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("late requeue")
	}
	retire := func() error {
		_, err := s.Retire(ctx, connect.NewRequest(&v1.RetireExecution{TurnId: turn, ThroughEpoch: 12}))
		return err
	}
	if retire() == nil {
		t.Fatal("lost pending settlement")
	}
	if !cancel(holder.Load().(string)) {
		t.Fatal("holder failed")
	}
	if err := retire(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.DB.Exists(ctx, key, keys[1], keys[2]).Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestDeletedSourceCancelsOnlyItsOwnWork(t *testing.T) {
	s, ctx := fixture(t), t.Context()
	const turn = "deleted-turn"
	key := durable.TurnKey(s.Deployment, turn)
	prefix := durable.Prefix(s.Deployment, durable.Partition(turn))
	if err := s.DB.HSet(ctx, key, "phase", "parked", "epoch", 3).Err(); err != nil {
		t.Fatal(err)
	}
	s.DB.HSet(ctx, prefix+"scopes", turn, "owner", "another", "other")
	for _, name := range []string{"admission", "signal", "cleanup", "settlement", "delivery"} {
		if _, err := s.Schedule(ctx, connect.NewRequest(&v1.ScheduleRequest{Id: "pending", Queue: name, TurnId: turn})); err != nil {
			t.Fatal(err)
		}
	}
	retire := func(epoch uint64, deleted bool) error {
		_, err := s.Retire(ctx, connect.NewRequest(&v1.RetireExecution{TurnId: turn, ThroughEpoch: epoch, Deleted: deleted}))
		return err
	}
	if retire(3, false) == nil || retire(2, true) == nil || s.DB.SCard(ctx, key+":pending").Val() != 5 {
		t.Fatal("retirement fence failed")
	}
	if err := retire(3, true); err != nil {
		t.Fatal(err)
	}
	if err := retire(0, true); err != nil {
		t.Fatal(err)
	}
	if s.DB.HExists(ctx, prefix+"scopes", turn).Val() || s.DB.HGet(ctx, prefix+"scopes", "another").Val() != "other" {
		t.Fatal("leaked or removed a foreign scope")
	}
	for _, name := range []string{"admission", "signal", "cleanup", "settlement", "delivery"} {
		keys := s.eventKeys(turn, name, "pending")
		if n, err := s.DB.Exists(ctx, keys...).Result(); err != nil || n != 0 {
			t.Fatal(name, err, n)
		}
	}
}

func TestConfirmedFailureRetirementCannotDiscardLiveWorkOrDeletion(t *testing.T) {
	s, ctx := fixture(t), t.Context()
	const turn = "terminal-error"
	key := durable.TurnKey(s.Deployment, turn)
	retire := func() error {
		_, err := s.Retire(ctx, connect.NewRequest(&v1.RetireExecution{TurnId: turn, ThroughEpoch: 3, Abandoned: true}))
		return err
	}
	for _, phase := range []string{"queued", "dispatched", "parking", "parked", "committing", "notifying", "done"} {
		if err := s.DB.HSet(ctx, key, "phase", phase, "epoch", 3).Err(); err != nil {
			t.Fatal(err)
		}
		if err := retire(); err == nil {
			t.Fatalf("retired %s without authorization", phase)
		}
	}
	if err := s.DB.HSet(ctx, key, "phase", "rejected").Err(); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"settlement", "delivery", "cleanup"} {
		if _, err := s.Schedule(ctx, connect.NewRequest(&v1.ScheduleRequest{Id: "job", Queue: q, TurnId: turn})); err != nil {
			t.Fatal(err)
		}
	}
	if retire() == nil || s.DB.SCard(ctx, key+":pending").Val() != 3 {
		t.Fatal("discarded pending deletion")
	}
	if _, err := s.Cancel(ctx, connect.NewRequest(&v1.CancelRequest{Id: "job", Queue: "cleanup", TurnId: turn})); err != nil {
		t.Fatal(err)
	}
	if err := retire(); err != nil {
		t.Fatal(err)
	}
	if s.DB.Exists(ctx, key, key+":pending").Val() != 0 {
		t.Fatal("leaked rejected work")
	}
}

func TestUnusedQueuesAreRejected(t *testing.T) {
	s := fixture(t)
	for _, queue := range []string{"checkpoint", "archive", "notification"} {
		if _, err := s.Schedule(t.Context(), connect.NewRequest(&v1.ScheduleRequest{TurnId: "t", Queue: queue, Id: "x"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("schedule %s: %v", queue, err)
		}
		if _, err := s.Due(t.Context(), connect.NewRequest(&v1.DueRequest{Queue: queue})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("due %s: %v", queue, err)
		}
	}
	if _, err := s.Due(t.Context(), connect.NewRequest(&v1.DueRequest{Queue: "delivery"})); err != nil {
		t.Error(err)
	}
}
