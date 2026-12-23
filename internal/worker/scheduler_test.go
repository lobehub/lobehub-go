package worker

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
)

func appendInbox(t *testing.T, s *Service, cmd *v1.Command) *v1.AppendResponse {
	t.Helper()
	reply, err := s.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: wake().TurnId, Generation: 1, Command: cmd, Wake: true}))
	if err != nil {
		t.Fatal(err)
	}
	return reply.Msg
}

func TestStartAppendInspectAcrossReplicas(t *testing.T) {
	ctx := t.Context()
	first := testScheduler(t, Config{})
	second := testScheduler(t, first.cfg)
	q := admission(wake(), dispatchPlan())
	if _, err := second.Wake(ctx, connect.NewRequest(q.Wake)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal("wake created unknown job", err)
	}
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			svc := []*Service{first, second}[i%2]
			res, err := svc.Start(ctx, connect.NewRequest(proto.CloneOf(q)))
			if err != nil || res.Msg.AcceptedSeq != 1 {
				t.Errorf("start dedup %v", err)
			}
		})
	}
	wg.Wait()
	for _, mutate := range []func(*v1.LaunchRequest){
		func(q *v1.LaunchRequest) { q.Digest = "changed" },
		func(q *v1.LaunchRequest) { q.Wake.WorkspaceKey = "other" },
		func(q *v1.LaunchRequest) { q.Plan.Generation++; q.Wake.Generation++ },
	} {
		changed := proto.CloneOf(q)
		mutate(changed)
		if _, err := first.Start(ctx, connect.NewRequest(changed)); connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatal("admission identity changed", err)
		}
	}
	j, err := first.store.next(nil)
	if err != nil || j == nil || j.Epoch != 1 || !j.acquire {
		t.Fatal("first claim missing", err)
	}
	if other, err := second.store.next(nil); err != nil || other != nil {
		t.Fatal("competing owner claimed active job", err)
	}
	var accepted atomic.Uint64
	for i := range 96 {
		wg.Go(func() {
			svc := []*Service{first, second}[i%2]
			cmd := &v1.Command{CommandId: fmt.Sprintf("follow-%02d", i%32), Kind: "followUps"}
			reply, err := svc.Append(ctx, connect.NewRequest(&v1.AppendRequest{TurnId: j.Turn, Generation: 1, Command: cmd}))
			if err != nil || reply.Msg.Sealed || reply.Msg.AcceptedSeq < 2 {
				t.Errorf("command rejected: %v", err)
				return
			}
			if !reply.Msg.Duplicate {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 32 {
		t.Fatal("duplicate command advanced cursor", accepted.Load())
	}
	response, err := second.Inspect(ctx, connect.NewRequest(&v1.InspectRequest{TurnId: j.Turn, IncludePlan: true}))
	if err != nil {
		t.Fatal(err)
	}
	r := response.Msg
	if r.AcceptedSeq != 33 || r.SeenSeq != 1 || r.Epoch != j.Epoch || r.WorkerId != first.store.workerID || r.ClaimId != j.ClaimID || r.LeaseUntilMs <= time.Now().UnixMilli() || len(r.Commands) != 0 || !proto.Equal(r.Plan, q.Plan) {
		t.Fatal("owner metadata or plan mismatch")
	}
	for after := uint64(0); after < r.AcceptedSeq; {
		page, err := second.store.inspect(ctx, &v1.InspectRequest{TurnId: j.Turn, AfterSeq: after, Limit: 7})
		if err != nil || len(page.Commands) == 0 || len(page.Commands) > 7 || page.Plan != nil {
			t.Fatal("invalid page", err)
		}
		for _, cmd := range page.Commands {
			after++
			if cmd.Seq != after || cmd.AcceptedAtMs <= 0 {
				t.Fatal("invalid command order")
			}
		}
	}
	byID, err := second.store.inspect(ctx, &v1.InspectRequest{TurnId: j.Turn, CommandId: "follow-13"})
	if err != nil || !byID.Duplicate || len(byID.Commands) != 1 || byID.Commands[0].CommandId != "follow-13" {
		t.Fatal("missing indexed command", err)
	}
	if _, err := second.Append(ctx, connect.NewRequest(&v1.AppendRequest{TurnId: j.Turn, Command: &v1.Command{CommandId: "follow-13", Kind: "stop"}})); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal("rebound command ID", err)
	}
	for _, cmd := range []*v1.Command{
		{Kind: "followUps", CommandId: "body", Text: "forbidden"},
		{Kind: "steer", CommandId: "legacy", Text: "forbidden"},
		{Kind: "receipt", CommandId: "unbound"},
	} {
		if _, err := second.Append(ctx, connect.NewRequest(&v1.AppendRequest{TurnId: j.Turn, Command: cmd})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal("malformed command accepted", err)
		}
	}
}

func TestParkKeepsNotificationsDormantAndRacesWake(t *testing.T) {
	for _, race := range []bool{false, true} {
		t.Run(fmt.Sprint("racing=", race), func(t *testing.T) {
			old, next := sharedFixture(t)
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			appendInbox(t, next.Service, &v1.Command{CommandId: "f1", Kind: "followUps"})
			until := time.Now().Add(time.Hour).UnixMilli()
			if err := old.park([]string{"action"}, until); !errors.Is(err, errInboxAhead) {
				t.Fatal("park swallowed concurrent notification", err)
			}
			if err := old.inboxAhead(t.Context(), false); err != nil {
				t.Fatal(err)
			}
			if old.j.Seen != 2 || !old.j.FollowUps {
				t.Fatal("notification flag was lost")
			}
			if err := old.park([]string{"action"}, until); err != nil {
				t.Fatal(err)
			}
			stop := &v1.Command{Kind: "stop", CommandId: "stop"}
			if race {
				appendInbox(t, next.Service, stop)
			}
			old.j.Phase = parked
			if err := old.store.remove(old.j, ""); err != nil {
				t.Fatal(err)
			}
			if !race {
				appendInbox(t, next.Service, &v1.Command{CommandId: "f2", Kind: "followUps"})
				if j, err := next.store.next(nil); err != nil || j != nil {
					t.Fatal("notification woke waiting turn", err)
				}
				appendInbox(t, next.Service, stop)
			}
			if !appendInbox(t, next.Service, stop).Duplicate {
				t.Fatal("duplicate stop not recognized")
			}
			for _, query := range []*v1.InspectRequest{{TurnId: old.j.Turn}, {TurnId: old.j.Turn, CommandId: "stop"}, {TurnId: old.j.Turn, CommandId: "missing"}} {
				res, err := next.Inspect(t.Context(), connect.NewRequest(query))
				if err != nil || !res.Msg.StopRequested || res.Msg.Phase != "parked" || res.Msg.Duplicate != (query.CommandId == "stop") {
					t.Fatal("lost stop request after parking", err)
				}
			}
			if err := reloadOwner(t, next); err != nil {
				t.Fatal(err)
			}
			if !next.j.acquire || next.j.Epoch != 2 || next.j.Phase != running || !next.j.FollowUps || next.j.Seen != 2 {
				t.Fatal("wake did not preserve durable cursor")
			}
			if err := next.sync(t.Context()); err != nil || next.state.NextIntent != "stopped" {
				t.Fatal("stop not applied", err)
			}
			if err := next.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			page, err := old.store.inspect(t.Context(), &v1.InspectRequest{TurnId: old.j.Turn})
			if err != nil || !page.StopRequested || page.SeenSeq != page.AcceptedSeq {
				t.Fatal("stop lost after acknowledgement", err)
			}
			for _, k := range old.store.keys(old.j.Turn)[:4] {
				if ttl := old.store.db.TTL(t.Context(), k).Val(); ttl != -1 {
					t.Fatal("execution data expires while active", ttl)
				}
			}
		})
	}
}

func TestImmutableBoundaryReplayedWithFreshLease(t *testing.T) {
	for _, phase := range []phase{parking, committing} {
		t.Run(string(phase), func(t *testing.T) {
			old, next := sharedFixture(t)
			addLocalRun(old, 256)
			var err error
			if phase == parking {
				err = old.park([]string{"action"}, time.Now().Add(time.Hour).UnixMilli())
			} else {
				old.state.NextIntent = "finish"
				err = old.seal(t.Context())
			}
			if err != nil {
				t.Fatal(err)
			}
			importTurn(t, next)
			if next.j.acquire || next.j.Phase != phase || next.j.Epoch != old.j.Epoch || next.j.ClaimID != old.j.ClaimID || next.j.token == old.j.token || !bytes.Equal(next.j.Park, old.j.Park) || !bytes.Equal(next.j.Commit, old.j.Commit) {
				t.Fatal("recovery reopened immutable boundary")
			}
			if err := old.store.remove(old.j, ""); !errors.Is(err, errSuperseded) {
				t.Fatal("lost owner settled new lease", err)
			}
			if phase == committing {
				if res := appendInbox(t, next.Service, &v1.Command{CommandId: "late", Kind: "stop"}); !res.Sealed || res.AcceptedSeq != 1 {
					t.Fatal("stop reopened commit")
				}
				page, err := next.store.inspect(t.Context(), &v1.InspectRequest{TurnId: old.j.Turn})
				if err != nil || page.StopRequested {
					t.Fatal("unaccepted stop changed sealed execution", err)
				}
				next.j.Phase = notifying
				next.j.SummaryJSON = `{"ok":true}`
				next.j.Commit = nil
				if err := next.store.update(next.j, 0); err != nil {
					t.Fatal(err)
				}
				if err := next.store.remove(next.j, ""); err != nil {
					t.Fatal(err)
				}
				k := next.store.keys(next.j.Turn)
				if next.store.db.ZCard(t.Context(), k[1]).Val() != 0 || next.store.db.ZScore(t.Context(), k[4], next.j.Turn).Val() < float64(time.Now().Add(time.Minute).UnixMilli()) || next.store.db.HGet(t.Context(), k[0], "summaryJson").Val() != next.j.SummaryJSON {
					t.Fatal("completion did not preserve pending work or remove runnable")
				}
			}
		})
	}
}

func TestSealingRaceRequiresCurrentSeen(t *testing.T) {
	tr := localJournal(t)
	addLocalRun(tr, 128)
	tr.state.NextIntent = "finish"
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	appendInbox(t, tr.Service, &v1.Command{Kind: "followUps", CommandId: "f"})
	if err := tr.seal(t.Context()); !errors.Is(err, errInboxAhead) {
		t.Fatal("sealed over inbox", err)
	}
	if err := tr.inboxAhead(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if !tr.shouldAdopt() || tr.j.Commit != nil || tr.j.CommitID != "" {
		t.Fatal("missing follow-up before retry")
	}
}

func TestReceiptEvidenceIsImmutable(t *testing.T) {
	tr := localJournal(t)
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", OwnerTurn: tr.j.Turn, OriginTurn: tr.j.Turn, Call: &v1.ToolCall{Name: "read", Id: "c"}}
	r := &v1.Receipt{ActionId: "a", DispatchId: "d", ReceiptId: "original", Status: "completed", ResultJson: `{"content":""}`}
	r.ResultDigest = sum([]byte(r.ResultJson))
	cmd := &v1.Command{CommandId: "r1", Kind: "receipt", Action: &v1.Action{Proposal: p, Version: 3, Status: "completed", Receipt: r}}
	if reply := appendInbox(t, tr.Service, cmd); reply.Duplicate || reply.AcceptedSeq != 2 {
		t.Fatal("first receipt not stored")
	}
	cmd.CommandId, r.ReceiptId, r.FinishedAtMs = "r2", "duplicate", 123
	if reply := appendInbox(t, tr.Service, cmd); !reply.Duplicate || reply.AcceptedSeq != 2 {
		t.Fatal("same dispatch advanced cursor twice")
	}
	r.ResultJson = `{"content":"conflict"}`
	r.ResultDigest = sum([]byte(r.ResultJson))
	if _, err := tr.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: tr.j.Turn, Command: cmd})); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal("conflicting result accepted", err)
	}
	page, err := tr.store.inspect(t.Context(), &v1.InspectRequest{TurnId: tr.j.Turn, CommandId: cmd.CommandId})
	if err != nil || page.AcceptedSeq != 2 || page.Commands[0].Action.Receipt.ReceiptId != "original" {
		t.Fatal("original receipt overwritten", err)
	}
}

func TestRedisFailureBeforeDispatch(t *testing.T) {
	for _, target := range []int{0, 1, 2, 3, 4, 5} {
		s := testScheduler(t, Config{})
		k := s.store.keys(wake().TurnId)
		if err := s.store.db.Set(t.Context(), k[target], "wrong type", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Start(t.Context(), connect.NewRequest(admission(wake(), dispatchPlan()))); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(target, err)
		}
		for i, key := range k {
			if i != target && s.store.db.Exists(t.Context(), key).Val() != 0 {
				t.Fatal("partial mutation")
			}
		}
	}
	s := testScheduler(t, Config{})
	if err := s.store.db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), connect.NewRequest(admission(wake(), dispatchPlan()))); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal("accepted offline start", err)
	}
	for _, id := range []string{"op", "op:{malformed}", "secondary"} {
		prefix := durable.Prefix(s.cfg.DeploymentID, durable.Partition(id))
		for _, key := range s.store.keys(id) {
			if !strings.HasPrefix(key, prefix) {
				t.Fatal("cross-slot scheduler key")
			}
		}
	}
}

func TestInspectPreservesOnlyLatestAcceptedRoute(t *testing.T) {
	old, next := sharedFixture(t)
	first := &v1.Command{Kind: "switch", CommandId: "first", Provider: "provider", Model: "m1"}
	last := &v1.Command{Kind: "switch", CommandId: "last", Provider: "provider", Model: "m2"}
	appendInbox(t, old.Service, first)
	appendInbox(t, next.Service, last)
	appendInbox(t, old.Service, &v1.Command{Kind: "followUps", CommandId: "pending"})
	if !appendInbox(t, old.Service, first).Duplicate {
		t.Fatal("duplicate changed route")
	}
	head, err := next.store.inspect(t.Context(), &v1.InspectRequest{TurnId: old.j.Turn})
	if err != nil || head.GetLatestSwitch().GetCommandId() != "last" || head.GetLatestSwitch().GetModel() != "m2" || head.AcceptedSeq != 4 || len(head.Commands) != 0 {
		t.Fatal("lost route after replay", err)
	}
}
