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
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

type Config struct {
	TraceS3                          TraceS3Config
	CheckpointRedisURL, DeploymentID string
	HostURL, AdapterURL, GatewayURL  string
	ServiceToken, GatewayToken       string
	PreviousServiceTokens            []string // still trusted for state written before a rotation
	MetricsToken                     string
	Concurrency                      int
	QueueLimit                       int
	TurnTimeout                      time.Duration
	renewal                          time.Duration // tests shorten the host authorization interval
}

type Service struct {
	traceConfigured bool
	shared          *sharedJournal
	diagnostics     *diagnostics
	pools           rpcPools
	metrics         workerMetrics
	cfg             Config
	store           *journal
	host            rpc.LeaseServiceClient
	adapter         rpc.AdapterServiceClient
	actions         rpc.ActionServiceClient
	views           sync.Map // operation ID -> *liveView
	signals         sync.Map // durable job key -> chan struct{}
	notify          chan struct{}
	stop            chan struct{} // no new claims
	idle            chan struct{} // the last claimed turn has left this worker
	turns           sync.WaitGroup
	once            sync.Once
	ready           atomic.Bool
	active          atomic.Int64
	wg              sync.WaitGroup
	cancel          context.CancelFunc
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
	for _, token := range cfg.PreviousServiceTokens {
		if len(token) < 32 || strings.TrimSpace(token) != token || token == cfg.GatewayToken {
			return nil, errors.New("invalid previous service token")
		}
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
	if cfg.Concurrency < 1 || cfg.Concurrency > 4096 || cfg.QueueLimit < 1 || cfg.TurnTimeout < time.Second {
		return nil, errors.New("invalid worker limits")
	}
	archive, err := openTraceArchive(cfg)
	if err != nil {
		return nil, err
	}
	cfg.TraceS3 = TraceS3Config{}
	shared, err := openShared(cfg)
	if err != nil {
		return nil, err
	}
	store := openJournal(shared, cfg.QueueLimit)
	pools := newRPCPools(cfg.Concurrency)
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{
		cfg: cfg, store: store, shared: shared, notify: make(chan struct{}, 1), stop: make(chan struct{}), idle: make(chan struct{}), cancel: cancel,
		pools:   pools,
		host:    rpc.NewLeaseServiceClient(pools.control, cfg.HostURL, connect.WithReadMaxBytes(16<<20)),
		adapter: rpc.NewAdapterServiceClient(pools.stream, cfg.AdapterURL, connect.WithReadMaxBytes(16<<20)),
		actions: rpc.NewActionServiceClient(pools.control, cfg.HostURL, connect.WithReadMaxBytes(8<<20)),
	}
	store.service = s
	s.diagnostics = newDiagnostics(s, archive)
	s.traceConfigured = archive != nil
	slog.Info("trace storage", "configured", s.traceConfigured)
	s.ready.Store(true)
	s.wg.Add(3)
	go s.listenHints(ctx)
	go s.writeDrafts(ctx)
	s.wg.Go(func() {
		gc, stopGC := context.WithCancel(ctx)
		defer stopGC()
		s.wg.Go(func() { s.collectExecutions(gc) })
		select {
		case <-s.stop:
		case <-ctx.Done():
		}
	})
	s.startDiagnostics(ctx)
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
		if !s.ready.Load() || s.store.db.Ping(context.Background()).Err() != nil {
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
	s.registerRuntime(register)
	s.registerTrace(register)
	register(rpc.NewDispatchServiceHandler(s, connect.WithReadMaxBytes(17<<20)))
	register(rpc.NewContextServiceHandler(s, connect.WithReadMaxBytes(16<<20)))
	register(rpc.NewViewServiceHandler(s, connect.WithReadMaxBytes(16<<10)))
	return mux
}

// Drain stops new claims. A running turn finishes the answer or tools already
// in flight, then hands its remaining steps to another worker. Shutdown cancels
// what is still in flight after the grace period. Recovery uses the last synced
// phase and never replays a model call.
func (s *Service) Drain() {
	s.once.Do(func() { s.ready.Store(false); close(s.stop) })
}

func (s *Service) draining() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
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
	return s.store.db.Close()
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
			key := j.Turn
			active[key] = true
			last = j.WorkspaceKey
			groups[key] = last
			counts[last]++
			s.active.Add(1)
			s.wg.Add(1)
			s.turns.Add(1)
			go func() {
				defer s.wg.Done()
				defer s.turns.Done()
				s.observe(mQueue, time.Since(time.Unix(0, j.Due)))
				defer func() { s.active.Add(-1); finished <- key }()
				deadline, cancel := context.WithTimeout(ctx, s.cfg.TurnTimeout)
				finishedLease := make(chan struct{})
				go s.store.keepLease(deadline, cancel, j, finishedLease)
				err := s.advance(deadline, j)
				cancel()
				<-finishedLease
				if errors.Is(err, errSuperseded) {
					return
				}
				if errors.Is(err, errHandover) {
					if err = s.store.retry(j, 0); err != nil {
						slog.Error("cannot hand over turn", "turn", j.Turn)
					}
					return
				}
				code := connect.CodeOf(err)
				if err == nil || settled(err) {
					reason := ""
					if err != nil {
						reason = code.String()
						s.metrics.rejected.Add(1)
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
				if err = s.store.retry(j, delay); err != nil {
					slog.Error("cannot reschedule pending turn", "turn", j.Turn)
				}
			}()
		}
		select {
		case <-s.stop:
			// Running turns still need inbox hints, live views and drafts.
			s.turns.Wait()
			close(s.idle)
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

// settled reports that the host has ended this turn's authority. A changed
// history means that another turn owns the branch, or that the topic or the
// message being answered was deleted. Ordinary edits never cause it.
func settled(err error) bool {
	var fault *connect.Error
	if errors.As(err, &fault) && fault.Code() == connect.CodeAborted {
		return fault.Message() == "HISTORY_CHANGED"
	}
	return definitive(connect.CodeOf(err))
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
