package worker

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/control"
)

type Config struct {
	CheckpointRedisURL, DeploymentID string
	HostURL, AdapterURL, GatewayURL  string
	ServiceToken, GatewayToken       string
	MetricsToken                     string
	Path                             string
	Concurrency                      int
	QueueLimit                       int
	TurnTimeout                      time.Duration
}

type Service struct {
	control      *control.Store
	snapshots    rpc.RecoveryObjectServiceClient
	shared       *sharedJournal
	pools        rpcPools
	metrics      workerMetrics
	streamStops  sync.Map // active single-model stop event -> context.CancelCauseFunc
	tracePick    sync.Mutex
	traceSending sync.Map // one in-flight batch per operation
	cfg          Config
	store        *journal
	host         rpc.TurnServiceClient
	adapter      rpc.AdapterServiceClient
	actions      rpc.ActionServiceClient
	traces       rpc.TraceServiceClient
	views        sync.Map // operation ID -> *liveView
	signals      sync.Map // durable job key -> chan struct{}
	notify       chan struct{}
	stop         chan struct{}
	once         sync.Once
	ready        atomic.Bool
	active       atomic.Int64
	wg           sync.WaitGroup
	cancel       context.CancelFunc
}

func New(cfg Config) (*Service, error) {
	for name, raw := range map[string]string{"host": cfg.HostURL, "adapter": cfg.AdapterURL, "gateway": cfg.GatewayURL} {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("invalid %s service URL", name)
		}
	}
	if len(cfg.ServiceToken) < 32 || len(cfg.GatewayToken) < 32 || cfg.ServiceToken == cfg.GatewayToken ||
		strings.TrimSpace(cfg.ServiceToken) != cfg.ServiceToken || strings.TrimSpace(cfg.GatewayToken) != cfg.GatewayToken {
		return nil, errors.New("distinct service and gateway tokens of at least 32 bytes required")
	}
	if token := cfg.MetricsToken; token != "" && (len(token) < 32 || strings.TrimSpace(token) != token || token == cfg.ServiceToken || token == cfg.GatewayToken) {
		return nil, errors.New("metrics requires a separate read-only token of at least 32 bytes")
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 8
	}
	if cfg.QueueLimit == 0 {
		cfg.QueueLimit = 4096
	}
	if cfg.TurnTimeout == 0 {
		cfg.TurnTimeout = 24 * time.Hour
	}
	if cfg.Path == "" || cfg.Concurrency < 1 || cfg.Concurrency > 4096 || cfg.QueueLimit < 1 || cfg.TurnTimeout < time.Second {
		return nil, errors.New("invalid journal path or worker limits")
	}
	store, err := openJournal(cfg.Path, cfg.QueueLimit)
	if err != nil {
		return nil, err
	}
	shared, err := openShared(cfg)
	if err != nil {
		store.db.Close()
		return nil, err
	}
	pools := newRPCPools(cfg.Concurrency)
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{
		cfg: cfg, store: store, shared: shared, notify: make(chan struct{}, 1), stop: make(chan struct{}), cancel: cancel,
		snapshots: rpc.NewRecoveryObjectServiceClient(pools.control, cfg.HostURL, connect.WithReadMaxBytes(8<<20)),
		pools:     pools,
		host:      rpc.NewTurnServiceClient(pools.control, cfg.HostURL, connect.WithReadMaxBytes(16<<20)),
		adapter:   rpc.NewAdapterServiceClient(pools.stream, cfg.AdapterURL, connect.WithReadMaxBytes(16<<20)),
		actions:   rpc.NewActionServiceClient(pools.control, cfg.HostURL, connect.WithReadMaxBytes(8<<20)),
		traces:    rpc.NewTraceServiceClient(pools.trace, cfg.HostURL, connect.WithReadMaxBytes(64<<10)),
	}
	if shared != nil {
		s.control = control.Using(shared.db, cfg.DeploymentID, cfg.ServiceToken)
	}
	s.ready.Store(true)
	s.wg.Add(1 + traceSenders)
	if shared != nil {
		s.wg.Add(4)
		go s.writeSnapshots(ctx)
		go s.recoverDiagnostics(ctx)
		go s.writeDrafts(ctx)
		go s.listenHints(ctx)
	}
	for range traceSenders {
		go s.shipDiagnostics(ctx)
	}
	go s.run(ctx)
	return s, nil
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	if s.cfg.MetricsToken != "" {
		mux.HandleFunc("GET /internal/v1/metrics", s.serveMetrics)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	register := func(path string, h http.Handler) {
		mux.Handle(path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte("Bearer "+s.cfg.ServiceToken), []byte(r.Header.Get("Authorization"))) != 1 {
				http.Error(w, "unauthenticated", http.StatusUnauthorized)
				return
			}
			h.ServeHTTP(w, r)
		}))
	}
	if s.control != nil {
		register(rpc.NewControlServiceHandler(s.control, connect.WithReadMaxBytes(128<<10)))
	}
	register(rpc.NewDispatchServiceHandler(s, connect.WithReadMaxBytes(16<<10)))
	register(rpc.NewContextServiceHandler(s, connect.WithReadMaxBytes(16<<20)))
	register(rpc.NewViewServiceHandler(s, connect.WithReadMaxBytes(16<<10)))
	return mux
}

// Drain stops new claims. Shutdown cancels in-flight RPCs after the grace
// period. Recovery uses the last synced phase and never replays a model call.
func (s *Service) Drain() {
	s.once.Do(func() { s.ready.Store(false); close(s.stop) })
}

func (s *Service) Shutdown(ctx context.Context) error {
	s.Drain()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-ctx.Done():
		s.cancel()
		<-done
	case <-done:
		s.cancel()
	}
	s.pools.closeIdle()
	if s.shared != nil {
		return errors.Join(s.shared.db.Close(), s.store.db.Close())
	}
	return s.store.db.Close()
}

func (s *Service) Wake(ctx context.Context, req *connect.Request[v1.WakeRequest]) (*connect.Response[v1.WakeResponse], error) {
	if req.Msg.Kind == "stop" {
		return s.stopStream(req.Msg)
	}
	if !s.ready.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("worker draining"))
	}
	r := req.Msg
	if strings.TrimSpace(r.TurnId) == "" || len(r.TurnId) > 256 || r.EventId == "" || len(r.EventId) > 256 || r.Generation == 0 || r.AcceptedSeq == 0 || len(r.WorkspaceKey) > 256 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid wake request"))
	}
	switch r.Kind {
	case "", "start", "command", "receipt", "resume", "final", "expire":
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid wake kind"))
	}
	start := time.Now()
	highest, err := s.store.enqueueTarget(r)
	s.elapsed(mWake, start)
	if err != nil {
		s.metrics.rejected.Add(1)
		switch {
		case errors.Is(err, errFull):
			return nil, connect.NewError(connect.CodeResourceExhausted, err)
		case errors.Is(err, errMismatch):
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		default:
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("cannot persist wake"))
		}
	}
	key := string((&job{Turn: r.TurnId, Generation: r.Generation}).key())
	s.wakeOwner(ctx, key, r.Kind, highest)
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return connect.NewResponse(&v1.WakeResponse{AcceptedSeq: highest}), nil
}

func (s *Service) run(ctx context.Context) {
	defer s.wg.Done()
	active := map[string]bool{}
	groups := map[string]string{}
	counts := map[string]int{}
	last := ""
	finished := make(chan string, s.cfg.Concurrency)
	retry := time.NewTicker(500 * time.Millisecond)
	defer retry.Stop()
	for {
		for s.ready.Load() && len(active) < s.cfg.Concurrency {
			j, err := s.store.nextFair(active, counts, last)
			if err != nil {
				slog.Error("cannot read dispatch journal")
				break
			}
			if j == nil {
				break
			}
			key := string(j.key())
			active[key] = true
			last = j.WorkspaceKey
			groups[key] = last
			counts[last]++
			s.active.Add(1)
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.observe(mQueue, time.Since(time.Unix(0, j.Due)))
				defer func() { s.active.Add(-1); finished <- key }()
				deadline, cancel := context.WithTimeout(ctx, s.cfg.TurnTimeout)
				defer cancel()
				err := s.advance(deadline, j)
				code := connect.CodeOf(err)
				if err == nil || definitive(code) {
					reason := ""
					if err != nil {
						reason = code.String()
						slog.Warn("turn rejected by host", "turn", j.Turn, "phase", j.Phase, "code", reason)
					}
					if err = s.store.remove(j, reason); err != nil {
						slog.Error("cannot remove settled job", "turn", j.Turn)
					}
					return
				}
				// No prompt, credentials, provider payload, or untrusted RPC error text.
				slog.Warn("turn pending", "turn", j.Turn, "phase", j.Phase, "retry", j.Retries, "code", connect.CodeOf(err).String())
				j.Retries++
				s.metrics.retries.Add(1)
				delay := time.Second << min(j.Retries-1, 6)
				if err = s.store.update(j, delay); err != nil {
					slog.Error("cannot save pending turn", "turn", j.Turn)
				}
			}()
		}
		select {
		case <-s.stop:
			return
		case <-s.notify:
		case key := <-finished:
			delete(active, key)
			group := groups[key]
			delete(groups, key)
			counts[group]--
			if counts[group] == 0 {
				delete(counts, group)
			}
		case <-retry.C:
		}
	}
}

func definitive(code connect.Code) bool {
	switch code {
	case connect.CodeInvalidArgument, connect.CodeAlreadyExists, connect.CodeNotFound, connect.CodeFailedPrecondition, connect.CodePermissionDenied:
		return true
	default:
		return false
	}
}

func request[T any](msg *T, token string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set("Authorization", "Bearer "+token)
	return req
}
