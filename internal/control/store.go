// Package control holds short-lived execution copies for the agent worker.
// The only source of an accepted transition is a committed host receipt.
package control

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

const Feature = "control.redis.v1"
const (
	timeout        = 3 * time.Second
	candidateLife  = 10 * time.Minute
	idleLife       = 30 * time.Minute
	maxLife        = 24 * time.Hour
	partitions     = 32
	maxExact       = 1<<53 - 1
	maxCommandSize = 96 << 10
	maxCommands    = 32
)

var (
	deploymentRE = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,80}$`)
	idRE         = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,256}$`)
	digestRE     = regexp.MustCompile(`^[a-f0-9]{64}$`)
	kindRE       = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,31}$`)
	wire         = proto.MarshalOptions{Deterministic: true}
)

type Store struct {
	db         *redis.Client
	deployment string
	signingKey []byte
}

func Open(raw, deployment, token string, concurrency int) (*Store, error) {
	u, err := url.Parse(raw)
	if !deploymentRE.MatchString(deployment) || len(token) < 32 || err != nil || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "rediss" && !(u.Scheme == "redis" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("invalid control store, use rediss or local loopback and a deployment identity")
	}
	opts, err := redis.ParseURL(raw)
	if err != nil {
		return nil, errors.New("invalid control store URL")
	}
	opts.MaxRetries = -1
	opts.PoolSize = min(64, max(4, concurrency+2))
	opts.MaxActiveConns = opts.PoolSize
	opts.MaxIdleConns = 4
	opts.ConnMaxIdleTime = time.Minute
	opts.ContextTimeoutEnabled = true
	opts.DialTimeout = timeout
	opts.ReadTimeout = timeout
	opts.WriteTimeout = timeout
	opts.PoolTimeout = timeout
	db := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := db.Ping(ctx).Err(); err != nil {
		db.Close()
		return nil, errors.New("control store unavailable")
	}
	return Using(db, deployment, token), nil
}

// Using shares one bounded Redis pool with the checkpoint writer.
// The caller validates the endpoint and owns the lifetime of the pool.
func Using(db *redis.Client, deployment, token string) *Store {
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte("lobehub.loop.control.v1\x00" + deployment))
	return &Store{db: db, deployment: deployment, signingKey: mac.Sum(nil)}
}

func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Available(ctx context.Context) bool {
	if s == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return s.db.Ping(ctx).Err() == nil
}

// Use one cluster hash slot per bounded scheduling shard. Tenant and turn
// identities remain in the keys. No operation needs SCAN or a global lock.
func shard(partition string) uint32 {
	n, _ := strconv.ParseUint(partition[:2], 16, 8)
	return uint32(n) % partitions
}
func (s *Store) prefix(shard uint32) string {
	return fmt.Sprintf("loop:ctl:v1:{%s:%02d}:", s.deployment, shard)
}

type keys struct{ prepare, head, command, queue, commands string }

func (s *Store) keys(i *v1.ControlIntent) keys {
	k := i.Key
	prefix := s.prefix(shard(k.Partition))
	turn := prefix + k.Partition + ":turn:" + k.TurnId
	return keys{
		prepare: prefix + "pending:" + i.Ref,
		head:    turn + ":head", command: prefix + k.Partition + ":binding:" + i.RequestKey,
		queue: prefix + "due", commands: turn + ":commands",
	}
}
func safeHead(h *v1.ControlHead) bool {
	if h == nil {
		return false
	}
	if h.Revision == 0 {
		return h.Ref == "" && h.Epoch == 0 && h.Generation == 0 && h.AcceptedSeq == 0
	}
	return digestRE.MatchString(h.Ref) && h.Revision <= maxExact && h.Epoch <= maxExact && h.Generation > 0 && h.Generation <= maxExact && h.AcceptedSeq > 0 && h.AcceptedSeq <= maxExact
}
func reference(i *v1.ControlIntent) string {
	k, h := i.Key, i.Previous
	values := []string{"v1", k.DeploymentId, k.Partition, k.TurnId, h.Ref, strconv.FormatUint(h.Revision, 10), strconv.FormatUint(h.Epoch, 10), strconv.FormatUint(h.Generation, 10), strconv.FormatUint(h.AcceptedSeq, 10), i.Kind, i.RequestKey, i.Digest}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(values, "\n"))))
}
func invalid() error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New("invalid control transition"))
}
func denied() error {
	return connect.NewError(connect.CodePermissionDenied, errors.New("wrong deployment"))
}
func conflict() error {
	return connect.NewError(connect.CodeAborted, errors.New("control version conflict"))
}
func unavailable() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("control store unavailable"))
}
func corrupt() error {
	return connect.NewError(connect.CodeDataLoss, errors.New("control copy failed validation"))
}
func alreadyUsed() error {
	return connect.NewError(connect.CodeAlreadyExists, errors.New("control identity already used"))
}

func (s *Store) checkKey(k *v1.ControlKey) error {
	if k == nil || !digestRE.MatchString(k.Partition) || !idRE.MatchString(k.TurnId) {
		return invalid()
	}
	if k.DeploymentId != s.deployment {
		return denied()
	}
	return nil
}
func (s *Store) check(i *v1.ControlIntent) error {
	if i == nil {
		return invalid()
	}
	if err := s.checkKey(i.Key); err != nil {
		return err
	}
	if !safeHead(i.Previous) || !kindRE.MatchString(i.Kind) || !digestRE.MatchString(i.Digest) || !digestRE.MatchString(i.RequestKey) || i.Ref != reference(i) {
		return invalid()
	}
	return nil
}
func (s *Store) sign(domain string, body []byte) []byte {
	tag := hmac.New(sha256.New, s.signingKey)
	tag.Write([]byte(domain))
	tag.Write([]byte{0})
	tag.Write(body)
	return append(tag.Sum(nil), body...)
}
func (s *Store) verify(domain, record string) ([]byte, bool) {
	if len(record) <= sha256.Size {
		return nil, false
	}
	raw := []byte(record)
	body := raw[sha256.Size:]
	return body, hmac.Equal(s.sign(domain, body)[:sha256.Size], raw[:sha256.Size])
}
func (s *Store) signedMessage(domain string, m proto.Message) []byte {
	data, _ := wire.Marshal(m)
	return s.sign(domain, data)
}
func (s *Store) binding(i *v1.ControlIntent) string {
	return string(s.sign(s.keys(i).command, []byte(i.Key.TurnId+"\n"+i.Digest)))
}
