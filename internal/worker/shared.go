package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"net"
	"net/url"
	"regexp"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/redis/go-redis/v9"
	bolt "go.etcd.io/bbolt"
)

const (
	sharedFeature     = "checkpoint.redis.v1"
	checkpointTimeout = 3 * time.Second
	checkpointTTL     = 24 * time.Hour
	checkpointIdle    = 30 * time.Minute
)

type sharedJournal struct {
	snapshotsSaved, snapshotsDropped, snapshotsLoaded, snapshotMisses atomic.Uint64
	pendingSnapshots                                                  chan snapshotWork
	snapshotSlots                                                     chan struct{}
	peers                                                             peerViews
	missedBackups, recoveredBackups, repaired, adopted                atomic.Uint64
	drafts                                                            chan draftUpdate
	dropped                                                           atomic.Uint64
	db                                                                *redis.Client
	deployment, prefix                                                string
	signingKey                                                        []byte
}

func openShared(cfg Config) (*sharedJournal, error) {
	if cfg.CheckpointRedisURL == "" {
		return nil, nil
	}
	if !regexp.MustCompile(`^[a-zA-Z0-9_-]{1,80}$`).MatchString(cfg.DeploymentID) {
		return nil, errors.New("shared checkpoints require a deployment ID")
	}
	u, err := url.Parse(cfg.CheckpointRedisURL)
	if err != nil || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" ||
		u.Scheme != "rediss" && (u.Scheme != "redis" || u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback()) {
		return nil, errors.New("checkpoint Redis requires rediss or loopback")
	}
	opt, err := redis.ParseURL(cfg.CheckpointRedisURL)
	if err != nil {
		return nil, errors.New("invalid checkpoint Redis endpoint")
	}
	opt.MaxRetries = -1
	opt.PoolSize = min(64, cfg.Concurrency+4)
	opt.MaxActiveConns = opt.PoolSize
	opt.MaxIdleConns = 4
	opt.ConnMaxIdleTime = time.Minute
	opt.ContextTimeoutEnabled = true
	opt.DialTimeout = checkpointTimeout
	opt.ReadTimeout = checkpointTimeout
	opt.WriteTimeout = checkpointTimeout
	opt.PoolTimeout = checkpointTimeout
	db := redis.NewClient(opt)
	ctx, cancel := context.WithTimeout(context.Background(), checkpointTimeout)
	defer cancel()
	if db.Ping(ctx).Err() != nil {
		db.Close()
		return nil, errors.New("checkpoint Redis unavailable")
	}
	mac := hmac.New(sha256.New, []byte(cfg.ServiceToken))
	mac.Write([]byte("lobehub.loop.checkpoint.v1\x00" + cfg.DeploymentID))
	return &sharedJournal{db: db, pendingSnapshots: make(chan snapshotWork, 2), snapshotSlots: make(chan struct{}, 2), drafts: make(chan draftUpdate, 128), deployment: cfg.DeploymentID, prefix: "loop:cp:v1:" + fingerprint([]byte(cfg.DeploymentID)) + ":", signingKey: mac.Sum(nil)}, nil
}
func (s *Service) capabilities() []string {
	flags := features()
	if s.shared != nil {
		flags = append(flags, sharedFeature)
	}
	return flags
}
func (s *Service) storeID() string {
	if s.shared == nil {
		return ""
	}
	return s.shared.deployment
}
func (s *sharedJournal) mac(domain string, payload []byte) []byte {
	tag := hmac.New(sha256.New, s.signingKey)
	tag.Write([]byte(domain))
	tag.Write([]byte{0})
	tag.Write(payload)
	return tag.Sum(nil)
}
func (s *sharedJournal) signed(domain string, payload []byte) []byte {
	return append(s.mac(domain, payload), payload...)
}
func (s *sharedJournal) verify(domain string, raw []byte) ([]byte, bool) {
	if len(raw) <= sha256.Size {
		return nil, false
	}
	body := raw[sha256.Size:]
	return body, hmac.Equal(raw[:sha256.Size], s.mac(domain, body))
}
func staleLease() error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New("checkpoint lease superseded"))
}
func unavailable() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("shared journal unavailable"))
}

// Hints never contain message content or authorize execution. A lost hint
// costs a Sync interval. The host inbox cursor still fences every seal.
func (s *Service) listenHints(ctx context.Context) {
	defer s.wg.Done()
	c := s.shared
	query := c.peerChannel(s.store.workerID, false)
	reply := c.peerChannel(s.store.workerID, true)
	sub := c.db.Subscribe(ctx, c.prefix+"wake", query, reply)
	defer sub.Close()
	events := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return
		case event, ok := <-events:
			if !ok {
				return
			}
			switch event.Channel {
			case query:
				s.servePeerView(ctx, query, event.Payload)
				continue
			case reply:
				c.receivePeerView(reply, event.Payload)
				continue
			}
			if len(event.Payload) > 512 {
				continue
			}
			if payload, valid := c.verify("wake", []byte(event.Payload)); valid && len(payload) > 8 {
				s.remoteTarget(payload[8:], binary.BigEndian.Uint64(payload))
			}
		}
	}
}

// Update only an existing job on its real owner. This is a hint to
// pull the host inbox, not a second delivery of the command itself.
func (s *Service) remoteTarget(key []byte, seq uint64) {
	if _, ok := s.signals.Load(string(key)); !ok {
		return
	}
	advanced := false
	err := s.store.db.Update(func(tx *bolt.Tx) error {
		inbox := tx.Bucket(targets)
		prev := inbox.Get(key)
		if len(prev) != 8 || binary.BigEndian.Uint64(prev) >= seq || tx.Bucket(jobs).Get(key) == nil {
			return nil
		}
		advanced = true
		return inbox.Put(key, binary.BigEndian.AppendUint64(nil, seq))
	})
	if err == nil && advanced {
		s.signalOwner(string(key))
	}
}
func (s *Service) signalOwner(key string) bool {
	if found, ok := s.signals.Load(key); ok {
		select {
		case found.(chan struct{}) <- struct{}{}:
		default:
		}
		return true
	}
	return false
}
func (s *Service) wakeOwner(ctx context.Context, key, kind string, seq uint64) {
	if s.signalOwner(key) || s.shared == nil || kind == "start" || kind == "resume" || kind == "final" {
		return
	}
	call, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	c := s.shared
	_ = c.db.Publish(call, c.prefix+"wake", c.signed("wake", append(binary.BigEndian.AppendUint64(nil, seq), key...))).Err()
}
