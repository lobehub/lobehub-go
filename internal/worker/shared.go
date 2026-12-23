package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
)

const (
	sharedFeature     = "checkpoint.redis.v1"
	checkpointTimeout = 3 * time.Second
)

type sharedJournal struct {
	peers              peerViews
	drafts             chan draftUpdate
	dropped            atomic.Uint64
	db                 *redis.Client
	deployment, prefix string
	signingKey         []byte
	// Keys of rotated service tokens. They verify older state and never sign.
	previousKeys [][]byte
}

func openShared(cfg Config) (*sharedJournal, error) {
	db, err := durable.Open(cfg.CheckpointRedisURL, cfg.DeploymentID, cfg.Concurrency)
	if err != nil {
		return nil, err
	}
	key := func(token string) []byte {
		mac := hmac.New(sha256.New, []byte(token))
		mac.Write([]byte("lobehub.loop.checkpoint.v1\x00" + cfg.DeploymentID))
		return mac.Sum(nil)
	}
	var previous [][]byte
	for _, token := range cfg.PreviousServiceTokens {
		previous = append(previous, key(token))
	}
	return &sharedJournal{previousKeys: previous, db: db, drafts: make(chan draftUpdate, 128), deployment: cfg.DeploymentID, prefix: "loop:cp:v1:" + fingerprint([]byte(cfg.DeploymentID)) + ":", signingKey: key(cfg.ServiceToken)}, nil
}
func (s *Service) capabilities() []string {
	flags := features()
	if s.shared != nil {
		flags = append(flags, sharedFeature, "execution.redis.v1")
	}
	return flags
}
func (s *Service) storeID() string {
	if s.shared == nil {
		return ""
	}
	return s.shared.deployment
}
func signature(key []byte, domain string, payload []byte) []byte {
	tag := hmac.New(sha256.New, key)
	tag.Write([]byte(domain))
	tag.Write([]byte{0})
	tag.Write(payload)
	return tag.Sum(nil)
}
func (s *sharedJournal) signed(domain string, payload []byte) []byte {
	return append(signature(s.signingKey, domain, payload), payload...)
}
func (s *sharedJournal) verify(domain string, raw []byte) ([]byte, bool) {
	if len(raw) <= sha256.Size {
		return nil, false
	}
	tag, body := raw[:sha256.Size], raw[sha256.Size:]
	valid := hmac.Equal(tag, signature(s.signingKey, domain, body))
	for _, key := range s.previousKeys {
		valid = valid || hmac.Equal(tag, signature(key, domain, body))
	}
	return body, valid
}
func staleLease() error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New("checkpoint lease superseded"))
}
func unavailable() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("shared journal unavailable"))
}

// Pub/Sub only shortens the time to re-read the durable inbox.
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
		case <-s.idle:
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

func (s *Service) remoteTarget(key []byte, _ uint64) { s.signalOwner(string(key)) }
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
