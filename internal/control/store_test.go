package control

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

func hash(value string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(value))) }

func fixture(t *testing.T) (*Store, *v1.ControlIntent) {
	t.Helper()
	endpoint := os.Getenv("LOOP_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set LOOP_TEST_REDIS_URL to a local disposable Redis")
	}
	if !strings.HasPrefix(endpoint, "redis://127.0.0.1:") {
		t.Fatal("requires loopback")
	}
	deployment := fmt.Sprintf("t%d", time.Now().UnixNano())
	store, err := Open(endpoint, deployment, strings.Repeat("s", 32), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	key := &v1.ControlKey{DeploymentId: deployment, Partition: hash("workspace:demo"), TurnId: "op_go_test"}
	intent := &v1.ControlIntent{Key: key, Previous: &v1.ControlHead{}, Kind: "start", RequestKey: hash("command-1"), Digest: hash("send")}
	intent.Ref = reference(intent)
	return store, intent
}

func receipt(t *testing.T, i *v1.ControlIntent, seq uint64) *v1.ControlReceipt {
	t.Helper()
	body, err := proto.Marshal(&v1.Command{Seq: seq, Kind: i.Kind, CommandId: i.RequestKey, Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	return &v1.ControlReceipt{Intent: i, Head: &v1.ControlHead{Revision: i.Previous.Revision + 1, Ref: i.Ref, Epoch: 1, Generation: 1, AcceptedSeq: seq}, Phase: "claimed", Command: body}
}

func TestPreparedDoesNotPublishAndInspectionIsScoped(t *testing.T) {
	s, i := fixture(t)
	ctx := t.Context()
	a, err := s.Prepare(ctx, connect.NewRequest(i))
	if err != nil || a.Msg.Duplicate || a.Msg.Ref != i.Ref {
		t.Fatal(a, err)
	}
	b, err := s.Prepare(ctx, connect.NewRequest(i))
	if err != nil || !b.Msg.Duplicate || a.Msg.ExpiresAtMs != b.Msg.ExpiresAtMs {
		t.Fatal(b, err)
	}
	conflicting := proto.Clone(i).(*v1.ControlIntent)
	conflicting.Digest = hash("wrong")
	conflicting.Ref = reference(conflicting)
	if _, err := s.Prepare(ctx, connect.NewRequest(conflicting)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal("pending identity", err)
	}
	lookup := &v1.ControlLookup{Key: i.Key, RequestKey: i.RequestKey, Limit: 4}
	pending, err := s.Inspect(ctx, connect.NewRequest(lookup))
	if err != nil || pending.Msg.Head != nil || len(pending.Msg.Commands) != 0 {
		t.Fatal(pending, err)
	}
	r := receipt(t, i, 1)
	for range 2 {
		if _, err := s.Publish(ctx, connect.NewRequest(r)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := s.Inspect(ctx, connect.NewRequest(lookup))
	if err != nil || page.Msg.GetHead().GetRef() != i.Ref || page.Msg.AcceptedDigest != i.Digest || len(page.Msg.Commands) != 1 || page.Msg.MissingPrefix {
		t.Fatal(page, err)
	}
	other := proto.Clone(i).(*v1.ControlIntent)
	other.Key.TurnId = "op_b"
	other.Digest = hash("other")
	other.Ref = reference(other)
	if _, err := s.Prepare(ctx, connect.NewRequest(other)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal(err)
	}
	other.Key.Partition = hash("workspace:other")
	other.Ref = reference(other)
	if _, err := s.Prepare(ctx, connect.NewRequest(other)); err != nil {
		t.Fatal(err)
	}
	other.Key.DeploymentId = "not-this-service"
	if _, err := s.Prepare(ctx, connect.NewRequest(other)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal(err)
	}
}

func TestControlConcurrentCASAndFencedCleanup(t *testing.T) {
	s, i := fixture(t)
	ctx := t.Context()
	if _, err := s.Prepare(ctx, connect.NewRequest(i)); err != nil {
		t.Fatal(err)
	}
	first := receipt(t, i, 1)
	if _, err := s.Publish(ctx, connect.NewRequest(first)); err != nil {
		t.Fatal(err)
	}
	makeNext := func(command string) *v1.ControlReceipt {
		n := proto.Clone(i).(*v1.ControlIntent)
		n.RequestKey = hash(command)
		n.Kind = "steer"
		n.Digest = hash("data:" + command)
		n.Previous = first.Head
		n.Ref = reference(n)
		if _, err := s.Prepare(ctx, connect.NewRequest(n)); err != nil {
			t.Fatal(err)
		}
		return receipt(t, n, 2)
	}
	left, right := makeNext("a"), makeNext("b")
	success := make(chan bool, 2)
	for _, r := range []*v1.ControlReceipt{left, right} {
		go func() { _, err := s.Publish(ctx, connect.NewRequest(r)); success <- err == nil }()
	}
	if (<-success) == (<-success) {
		t.Fatal("two or zero winners")
	}
	removed, err := s.Release(ctx, connect.NewRequest(&v1.ControlRelease{Key: i.Key, Through: first.Head}))
	if err != nil || removed.Msg.Removed {
		t.Fatal("stale cleanup", err)
	}
	page, err := s.Inspect(ctx, connect.NewRequest(&v1.ControlLookup{Key: i.Key, Limit: 4}))
	if err != nil || len(page.Msg.Commands) != 2 || page.Msg.Head.Revision != 2 {
		t.Fatal(page, err)
	}
	removed, err = s.Release(ctx, connect.NewRequest(&v1.ControlRelease{Key: i.Key, Through: page.Msg.Head}))
	if err != nil || !removed.Msg.Removed {
		t.Fatal(err)
	}
	if _, err = s.Publish(ctx, connect.NewRequest(first)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("old copy resurrected", err)
	}
}

func TestPendingClaimLeaseAndColdRebuild(t *testing.T) {
	s, i := fixture(t)
	ctx := context.Background()
	if _, err := s.Prepare(ctx, connect.NewRequest(i)); err != nil {
		t.Fatal(err)
	}
	k := s.keys(i)
	if err := s.db.ZAdd(ctx, k.queue, redis.Z{Score: 1, Member: k.prepare}).Err(); err != nil {
		t.Fatal(err)
	}
	req := connect.NewRequest(&v1.PendingRequest{DeploymentId: s.deployment, Shard: shard(i.Key.Partition), Limit: 10})
	for _, n := range []int{1, 0} {
		p, err := s.ClaimPending(ctx, req)
		if err != nil || len(p.Msg.Items) != n {
			t.Fatal(p, err)
		}
	}
	r := receipt(t, i, 1)
	if err := s.db.Del(ctx, k.prepare, k.head, k.commands, k.command).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Publish(ctx, connect.NewRequest(r)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	r.Restore = true
	if _, err := s.Publish(ctx, connect.NewRequest(r)); err != nil {
		t.Fatal(err)
	}
	if err := s.db.HSet(ctx, k.commands, "1", "corrupt").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Inspect(ctx, connect.NewRequest(&v1.ControlLookup{Key: i.Key, Limit: 4})); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}

func TestInvalidRedisConfig(t *testing.T) {
	for _, url := range []string{"redis://unsafe.invalid:6379", "https://localhost/", "redis://localhost?protocol=2"} {
		if _, err := Open(url, "demo", strings.Repeat("s", 32), 2); err == nil {
			t.Fatal(url)
		}
	}
}

func TestBindingIntegrityColdStartAndRetirement(t *testing.T) {
	s, i := fixture(t)
	ctx := t.Context()
	k := s.keys(i)
	if _, err := s.Prepare(ctx, connect.NewRequest(i)); err != nil {
		t.Fatal(err)
	}
	r := receipt(t, i, 1)
	if _, err := s.Publish(ctx, connect.NewRequest(r)); err != nil {
		t.Fatal(err)
	}
	read := connect.NewRequest(&v1.ControlLookup{Key: i.Key, RequestKey: i.RequestKey, Limit: 2})
	old, err := s.db.Get(ctx, k.command).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.db.Set(ctx, k.command, old+"x", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Inspect(ctx, read); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("unsigned identity: %v", err)
	}
	if err = s.db.Del(ctx, k.head, k.commands, k.command).Err(); err != nil {
		t.Fatal(err)
	}
	page, err := s.Inspect(ctx, read)
	if err != nil || page.Msg.Head != nil || !page.Msg.MissingPrefix {
		t.Fatal(page, err)
	}
	next := &v1.ControlIntent{Key: i.Key, Previous: r.Head, Kind: "input", RequestKey: hash("command-2"), Digest: hash("second")}
	next.Ref = reference(next)
	if _, err = s.Prepare(ctx, connect.NewRequest(next)); err != nil {
		t.Fatal(err)
	}
	r2 := receipt(t, next, 2)
	if _, err = s.Publish(ctx, connect.NewRequest(r2)); err != nil {
		t.Fatal(err)
	}
	page, err = s.Inspect(ctx, read)
	if err != nil || !page.Msg.MissingPrefix || len(page.Msg.Commands) != 0 || page.Msg.Head.Revision != 2 {
		t.Fatal(page, err)
	}
	read.Msg.AfterSeq = 1
	page, err = s.Inspect(ctx, read)
	if err != nil || len(page.Msg.Commands) != 1 {
		t.Fatal(page, err)
	}
	closeIntent := &v1.ControlIntent{Key: i.Key, Previous: r2.Head, Kind: "park", RequestKey: hash("park"), Digest: hash("park-2")}
	closeIntent.Ref = reference(closeIntent)
	if _, err = s.Prepare(ctx, connect.NewRequest(closeIntent)); err != nil {
		t.Fatal(err)
	}
	parked := receipt(t, closeIntent, 2)
	parked.Phase = "parked"
	parked.Command = nil
	if _, err = s.Publish(ctx, connect.NewRequest(parked)); err != nil {
		t.Fatal(err)
	}
	if n, err := s.db.Exists(ctx, k.commands).Result(); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if ttl, err := s.db.TTL(ctx, k.head).Result(); ttl <= 0 || ttl > idleLife || err != nil {
		t.Fatal(ttl, err)
	}
}

func nextIntent(i *v1.ControlIntent, committed *v1.ControlHead, kind string) *v1.ControlIntent {
	next := proto.Clone(i).(*v1.ControlIntent)
	next.Kind = kind
	next.Previous = committed
	next.RequestKey = hash(fmt.Sprintf("%s-%d", kind, committed.Revision))
	next.Digest = hash("data:" + next.RequestKey)
	next.Ref = reference(next)
	return next
}

func TestPrepareAfterRollbackOfAcknowledgedHead(t *testing.T) {
	s, i := fixture(t)
	ctx := t.Context()
	advance := func(i *v1.ControlIntent, seq uint64) *v1.ControlHead {
		t.Helper()
		if _, err := s.Prepare(ctx, connect.NewRequest(i)); err != nil {
			t.Fatal(err)
		}
		r := receipt(t, i, seq)
		if _, err := s.Publish(ctx, connect.NewRequest(r)); err != nil {
			t.Fatal(err)
		}
		return r.Head
	}
	first := advance(i, 1)
	k := s.keys(i)
	old, err := s.db.Dump(ctx, k.head).Result()
	if err != nil {
		t.Fatal(err)
	}
	second := advance(nextIntent(i, first, "steer"), 2)
	if err = s.db.RestoreReplace(ctx, k.head, time.Minute, old).Err(); err != nil {
		t.Fatal(err)
	}
	// The host already ACKed revision 2. There is no pending job for it.
	stop := nextIntent(i, second, "stop")
	if _, err := s.Prepare(ctx, connect.NewRequest(stop)); err != nil {
		t.Fatal("acknowledged predecessor", err)
	}
	page, err := s.Inspect(ctx, connect.NewRequest(&v1.ControlLookup{Key: i.Key}))
	if err != nil || !proto.Equal(page.Msg.Head, first) {
		t.Fatal("prepare made a new head visible", page, err)
	}
	r := receipt(t, stop, 3)
	// The PG CAS must win, then only the current committed ref can restore.
	if _, err = s.Publish(ctx, connect.NewRequest(r)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("unconfirmed overwrite", err)
	}
	r.Restore = true
	if _, err = s.Publish(ctx, connect.NewRequest(r)); err != nil {
		t.Fatal(err)
	}
	page, err = s.Inspect(ctx, connect.NewRequest(&v1.ControlLookup{Key: i.Key, Limit: 3}))
	if err != nil || !proto.Equal(page.Msg.Head, r.Head) || !page.Msg.MissingPrefix || len(page.Msg.Commands) != 0 {
		t.Fatal(page, err)
	}
	for _, oldHead := range []*v1.ControlHead{second, proto.Clone(r.Head).(*v1.ControlHead)} {
		oldHead.Ref = hash("wrong predecessor")
		if _, err = s.Prepare(ctx, connect.NewRequest(nextIntent(i, oldHead, "steer"))); connect.CodeOf(err) != connect.CodeAborted {
			t.Fatal("older or conflicting predecessor", err)
		}
	}
}

func TestNonProjectedCommandsEvictExpiredPrefix(t *testing.T) {
	s, i := fixture(t)
	ctx := t.Context()
	for seq := uint64(1); seq <= 4*maxCommands; seq++ {
		if _, err := s.Prepare(ctx, connect.NewRequest(i)); err != nil {
			t.Fatal(err)
		}
		r := receipt(t, i, seq)
		if ((seq-1)/maxCommands)%2 == 1 {
			r.Command = nil
		}
		if _, err := s.Publish(ctx, connect.NewRequest(r)); err != nil {
			t.Fatal(err)
		}
		k := s.keys(i)
		n, err := s.db.HLen(ctx, k.commands).Result()
		if err != nil || n > maxCommands || seq%(2*maxCommands) == 0 && n != 0 {
			t.Fatalf("seq=%d retained=%d err=%v", seq, n, err)
		}
		i = nextIntent(i, r.Head, "steer")
	}
}
