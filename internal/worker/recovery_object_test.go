package worker

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

type snapshotSink struct {
	object    *v1.RecoveryObject
	requested *v1.RecoveryObjectRef
}

func (s *snapshotSink) Store(_ context.Context, req *connect.Request[v1.RecoveryObject]) (*connect.Response[v1.RecoveryObjectRef], error) {
	s.object = proto.CloneOf(req.Msg)
	return connect.NewResponse(s.object.Ref), nil
}

func (s *snapshotSink) Fetch(_ context.Context, req *connect.Request[v1.RecoveryObjectRef]) (*connect.Response[v1.RecoveryObject], error) {
	s.requested = proto.CloneOf(req.Msg)
	if s.object == nil {
		return nil, errors.New("absent")
	}
	return connect.NewResponse(s.object), nil
}

func snapshotFixture(t *testing.T) (*turn, *turn, *snapshotSink) {
	t.Helper()
	old, next := sharedFixture(t)
	sink := new(snapshotSink)
	old.snapshots, next.snapshots = sink, sink
	old.j.Attempt = "model-1"
	addLocalRun(old, 16384)
	next.input.LeaseTransfer.LastAttemptId = old.j.Attempt
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	select {
	case job := <-old.shared.pendingSnapshots:
		if !old.publishSnapshot(t.Context(), job) {
			t.Fatal("snapshot not accepted")
		}
		<-old.shared.snapshotSlots
	default:
		t.Fatal("no snapshot")
	}
	if sink.object.Ref.Revision == 0 || bytes.Contains(sink.object.Body, []byte(old.j.Turn)) {
		t.Fatal("unexpected snapshot")
	}
	return old, next, sink
}

func TestObjectOnlyAfterRedisMiss(t *testing.T) {
	for _, mode := range []string{"current", "missing", "uncertain", "absent", "corrupt", "wrong-scope"} {
		t.Run(mode, func(t *testing.T) {
			old, next, sink := snapshotFixture(t)
			if mode != "current" {
				if n, err := old.shared.db.Del(t.Context(), old.shared.keys(old.j, 1)[1]).Result(); err != nil || n != 1 {
					t.Fatal(n, err)
				}
			}
			switch mode {
			case "uncertain":
				next.input.LeaseTransfer.LastAttemptId = "already-sent-model-2"
			case "wrong-scope":
				next.input.UserId = "other"
			case "absent":
				sink.object = nil
			case "corrupt":
				sink.object.Body[0] ^= 1
				sink.object.Ref.Digest = fingerprint(sink.object.Body)
			}
			importTurn(t, next)
			if mode == "current" {
				if sink.requested != nil || next.inherited == nil || len(next.state.Runs) != 1 {
					t.Fatal("valid Redis ignored")
				}
				return
			}
			if !proto.Equal(sink.requested, next.recoveryRef()) || next.inherited != nil {
				t.Fatal("expected fenced object lookup without Redis COPY")
			}
			if mode == "absent" || mode == "corrupt" || mode == "wrong-scope" {
				if next.state.NextIntent != "interrupted" || !next.j.MissingCheckpoint || len(next.state.Runs) != 0 || next.shared.snapshotMisses.Load() != 1 {
					t.Fatal("resumed unsafe checkpoint")
				}
				return
			}
			if next.j.MissingCheckpoint || len(next.state.Runs) != 1 || !proto.Equal(next.state.Runs[0], old.state.Runs[0]) || next.shared.snapshotsLoaded.Load() != 1 {
				t.Fatal("snapshot not recovered")
			}
			if (next.state.NextIntent == "interrupted") != (mode == "uncertain") {
				t.Fatal("wrong intent", next.state.NextIntent)
			}
			if err := next.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			if err := old.checkpoint(running); err == nil {
				t.Fatal("old owner wrote after transfer")
			}
		})
	}
}

func TestObjectRejectsRebindingAndTruncation(t *testing.T) {
	_, next, sink := snapshotFixture(t)
	for _, change := range []func(*v1.RecoveryObject){
		func(o *v1.RecoveryObject) { o.Ref.TurnId += "other" },
		func(o *v1.RecoveryObject) { o.Ref.Generation++ },
		func(o *v1.RecoveryObject) { o.Ref.Epoch++ },
		func(o *v1.RecoveryObject) { o.Ref.ClaimId += "other" },
		func(o *v1.RecoveryObject) { o.Ref.Revision++ },
		func(o *v1.RecoveryObject) { o.Body = o.Body[:1]; o.Ref.Digest = fingerprint(o.Body) },
		func(o *v1.RecoveryObject) { o.Ref.Digest = "bad" },
	} {
		obj := proto.CloneOf(sink.object)
		change(obj)
		if _, _, err := next.openSnapshot(obj); err == nil {
			t.Fatal("accepted altered object")
		}
	}
	next.shared.deployment += "-other"
	if _, _, err := next.openSnapshot(sink.object); err == nil {
		t.Fatal("cross-deployment object")
	}
}

func TestObjectBoundedScheduling(t *testing.T) {
	old, _, _ := snapshotFixture(t)
	for i := 2; i <= 8; i++ {
		addLocalRun(old, 128)
		if err := old.checkpoint(running); err != nil {
			t.Fatal(err)
		}
	}
	if len(old.shared.pendingSnapshots) != 2 || old.shared.snapshotsDropped.Load() != 1 {
		t.Fatal("expected snapshots 2 and 4, dropped 8")
	}
	old.snapshotAt = time.Now().Add(-6 * time.Minute)
	<-old.shared.pendingSnapshots
	<-old.shared.snapshotSlots
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if len(old.shared.pendingSnapshots) != 2 {
		t.Fatal("no time-based snapshot")
	}
}

func TestCheckpointActionProjectionAndExpiry(t *testing.T) {
	for _, mode := range []string{"current", "updated", "older", "missing", "conflict", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			old, next := sharedFixture(t)
			a := &v1.Action{Proposal: &v1.Proposal{ActionId: "a1", DispatchId: "d1", ArgsDigest: sum([]byte("private")), Call: &v1.ToolCall{Name: "secret-tool", Id: "call"}}, Status: "pending", Version: 2}
			old.action(a)
			old.j.MirrorStarted = time.Now().Add(-checkpointTTL + 5*time.Minute).UnixMilli()
			if err := old.checkpoint(running); err != nil {
				t.Fatal(err)
			}
			key := old.shared.keys(old.j, 1)[1]
			client := old.shared.db
			ttl, err := client.PTTL(t.Context(), key).Result()
			if err != nil || ttl <= 0 || ttl > 5*time.Minute+time.Second {
				t.Fatal(ttl, err)
			}
			field := string(partID('a', 0))
			raw, err := client.HGet(t.Context(), key, field).Bytes()
			if err != nil || bytes.Contains(raw, []byte("secret-tool")) {
				t.Fatal("action not compact", err)
			}
			current := proto.CloneOf(a)
			next.input.Recovery = &v1.Recovery{LastApplied: 1, Actions: []*v1.Action{current}}
			switch mode {
			case "updated":
				current.Version++
				current.Status = "approved"
			case "older":
				current.Version--
			case "missing":
				next.input.Recovery.Actions = nil
			case "conflict":
				current.Status = "rejected"
			case "corrupt":
				if err := client.HSet(t.Context(), key, field, "{}").Err(); err != nil {
					t.Fatal(err)
				}
			}
			importTurn(t, next)
			if mode == "current" || mode == "updated" {
				if next.j.MissingCheckpoint || !proto.Equal(next.input.Recovery.Actions[0], current) || next.state.NextIntent == "interrupted" {
					t.Fatal("failed to use host action")
				}
				if err := next.checkpoint(running); err != nil {
					t.Fatal(err)
				}
			} else if !next.j.MissingCheckpoint || next.state.NextIntent != "interrupted" {
				t.Fatal("used contradictory projection")
			}
		})
	}
}

func TestSnapshotWriterStopsOnDrain(t *testing.T) {
	old, _ := sharedFixture(t)
	old.stop = make(chan struct{})
	old.wg.Add(1)
	go old.writeSnapshots(t.Context())
	old.Drain()
	done := make(chan struct{})
	go func() { old.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("waiting for shutdown timeout")
	}
}
