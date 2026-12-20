package worker

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
)

// Only synthetic owner coordinates cross a process boundary. The child
// reads its actual recovery data from Redis. A test-only hook restricts
// takeover to the epoch fence and the previous *business* hash.
type profileOwner struct{ Deployment, ServiceKey, PriorClaim string }
type profileTraffic struct{ Received, Sent, Commands uint64 }

func (dst *profileTraffic) add(src profileTraffic) {
	dst.Received += src.Received
	dst.Sent += src.Sent
	dst.Commands += src.Commands
}

type profileNetwork struct {
	Import, Setup, Steps, Drain profileTraffic
	DispatchNS                  []int64
	SetupNS                     int64
	Claim                       string
}
type measureMirror struct {
	rx, tx, cmd atomic.Uint64
	expected    atomic.Pointer[[]string]
}
type profileConn struct {
	net.Conn
	m *measureMirror
}

func (c profileConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.m.rx.Add(uint64(n))
	return n, err
}
func (c profileConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.m.tx.Add(uint64(n))
	return n, err
}
func (m *measureMirror) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := next(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return profileConn{c, m}, nil
	}
}
func (m *measureMirror) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		m.cmd.Add(1)
		if allowed := m.expected.Load(); allowed != nil {
			k := *allowed
			a := cmd.Args()
			switch {
			case cmd.Name() == "hgetall" && len(a) == 2 && a[1] == k[1]:
			case len(a) == 9 && a[3] == k[0] && a[4] == k[1] && a[8] == "freeze" &&
				(cmd.Name() == "evalsha" && a[1] == advanceCheckpoint.Hash() || cmd.Name() == "eval" && a[1] == checkpointSource):
			default:
				return errors.New("unexpected read during takeover")
			}
		}
		return next(ctx, cmd)
	}
}
func (m *measureMirror) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if m.expected.Load() != nil {
			return errors.New("unexpected pipeline during takeover")
		}
		return next(ctx, cmds)
	}
}
func (m *measureMirror) take() profileTraffic {
	return profileTraffic{m.rx.Swap(0), m.tx.Swap(0), m.cmd.Swap(0)}
}

func mirrorTestEndpoint(t *testing.T) string {
	t.Helper()
	endpoint := os.Getenv("LOOP_TEST_REDIS_URL")
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "redis" || !net.ParseIP(u.Hostname()).IsLoopback() || u.RawQuery != "" {
		t.Fatal("requires a dedicated numeric loopback Redis test URL")
	}
	return endpoint
}

func (owner *profileOwner) attach(t *testing.T, tr *turn) *measureMirror {
	t.Helper()
	c, err := openShared(Config{CheckpointRedisURL: mirrorTestEndpoint(t), DeploymentID: owner.Deployment, ServiceToken: owner.ServiceKey, Concurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	opts := *c.db.Options()
	c.db.Close()
	opts.MaxRetries = -1
	c.db = redis.NewClient(&opts)
	t.Cleanup(func() { c.db.Close() })
	m := new(measureMirror)
	c.db.AddHook(m)
	if c.db.Ping(t.Context()).Err() != nil {
		t.Fatal("Redis ping failed")
	}
	m.take()
	tr.shared = c
	tr.j.SharedID = owner.Deployment
	tr.input.Plan.LeaseUntilMs = time.Now().Add(120 * time.Second).UnixMilli()
	epoch := tr.j.Epoch
	if epoch > 1 {
		prior := epoch - 1
		keys := c.keys(tr.j, prior)
		m.expected.Store(&keys)
		tr.input.LeaseTransfer = &v1.LeaseTransfer{PriorEpoch: prior, PriorGeneration: prior, PriorClaimId: owner.PriorClaim, CheckpointStoreId: owner.Deployment}
	}
	return m
}

func (m *measureMirror) recover(t *testing.T, tr *turn, n int) {
	t.Helper()
	tr.input.LeaseTransfer.LastAttemptId = "request-" + strconv.Itoa(n)
	tr.input.Recovery = &v1.Recovery{LastApplied: 1}
	if err := tr.importOwner(); err != nil {
		t.Fatal(err)
	}
	m.expected.Store(nil)
	if tr.j.MissingCheckpoint || tr.j.TransferEpoch != tr.j.Epoch-1 {
		t.Fatal("checkpoint not imported")
	}
}

func releaseProfileEpoch(t *testing.T, tr *turn, epoch uint64) {
	t.Helper()
	tr.retire(epoch)
	select {
	case item := <-tr.shared.drafts:
		if err := tr.shared.saveDraft(t.Context(), item); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("retirement dropped")
	}
}

func checkMirrorDrain(t *testing.T, tr *turn, final bool) {
	t.Helper()
	ctx := t.Context()
	c := tr.shared
	if final {
		releaseProfileEpoch(t, tr, tr.j.Epoch)
		if err := c.db.Del(ctx, c.keys(tr.j, tr.j.Epoch)[0]).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if c.missedBackups.Load() != 0 || c.repaired.Load() != 0 {
		t.Fatal("unplanned outage")
	}
	if n, err := c.db.Exists(ctx, c.backupKeys(sum([]byte(tr.j.Operation))[0])...).Result(); err != nil || n != 0 {
		t.Fatal("unacknowledged diagnostic mirror")
	}
}
