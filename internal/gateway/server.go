// Package gateway serves the operations subset of the Agent Gateway v2
// protocol. The single-replica gateway keeps a bounded replay cache. Only
// TurnStore can commit a turn, revoke it or settle a charge.
package gateway

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/lobehub/lobehub-go/internal/bridge"
	"github.com/lobehub/lobehub-go/internal/device"
)

const (
	browserPath    = "/v2/ws"
	publishPath    = "/internal/v1/publish"
	ticketIssuer   = "urn:lobehub:loop"
	ticketAudience = "urn:lobehub:loop:gateway"

	writeTimeout     = 10 * time.Second
	maxFrameSize     = 1 << 20
	maxPendingBytes  = 4 << 20
	maxReplayBytes   = 2 << 20
	maxReplayEvents  = 1024
	maxSubscriptions = 256
	maxOperations    = 4096
	maxKeys          = 1 << 20
	maxCacheBytes    = 128 << 20
	browserIdle      = 180 * time.Second
	publisherIdle    = 15 * time.Minute
	retention        = 10 * time.Minute
)

type Config struct {
	// The Worker authenticates with a separate bearer credential. Only the
	// host issuing short-lived browser tickets shares JWTSecret.
	ServiceToken string
	JWTSecret    string
	// Absolute, exact HTTP(S) origins. Empty permits same-host clients only.
	AllowedOrigins []string
	// Optional. Public ingress must never expose the management routes.
	AdminToken                                              string
	CheckpointRedisURL, DeploymentID, HostURL, ReceiptToken string
	AgentBridge, DeviceBridge                               *bridge.Config
}

type Server struct {
	cfg    Config
	mux    *http.ServeMux
	ctx    context.Context
	cancel context.CancelFunc
	// All state transitions, replay and non-blocking queue operations share
	// one order. Network I/O and ticket verification happen outside this lock.
	mu          sync.Mutex
	connections sync.WaitGroup
	users       map[string]map[*browser]struct{}
	// Includes subscriptions that race ahead of the Worker's open.
	subscribers           map[string]map[*browser]struct{}
	ops                   map[string]*operation
	totalKeys             int
	replay                cache
	startedAt             int64
	devices               *device.Hub
	agentPeer, devicePeer *bridge.Pool
}

func New(cfg Config) (*Server, error) {
	if len(cfg.JWTSecret) < 32 || len(cfg.ServiceToken) < 32 || cfg.JWTSecret == cfg.ServiceToken ||
		strings.TrimSpace(cfg.JWTSecret) != cfg.JWTSecret || strings.TrimSpace(cfg.ServiceToken) != cfg.ServiceToken {
		return nil, errors.New("configure distinct gateway ticket and service secrets of at least 32 bytes")
	}
	cfg.AllowedOrigins = append([]string(nil), cfg.AllowedOrigins...)
	for i, origin := range cfg.AllowedOrigins {
		origin = strings.TrimSuffix(strings.TrimSpace(origin), "/")
		u, err := url.Parse(origin)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || strings.HasSuffix(u.Host, ":") ||
			origin != u.Scheme+"://"+u.Host || strings.ContainsAny(u.Host, "*?\\") {
			return nil, errors.New("each gateway origin must be an exact HTTP(S) origin")
		}
		cfg.AllowedOrigins[i] = origin
	}
	if cfg.AdminToken != "" && (len(cfg.AdminToken) < 32 || cfg.AdminToken == cfg.ServiceToken || cfg.AdminToken == cfg.JWTSecret || cfg.AdminToken == cfg.ReceiptToken) {
		return nil, errors.New("configure a separate admin token of at least 32 bytes")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg: cfg, mux: http.NewServeMux(), ctx: ctx, cancel: cancel,
		ops:         make(map[string]*operation),
		users:       make(map[string]map[*browser]struct{}),
		subscribers: make(map[string]map[*browser]struct{}),
		startedAt:   time.Now().UnixMilli(),
	}
	if err := s.configurePeers(); err != nil {
		_ = s.Close()
		return nil, err
	}
	if cfg.ReceiptToken != "" {
		var err error
		s.devices, err = device.New(device.Config{CheckpointRedisURL: cfg.CheckpointRedisURL, DeploymentID: cfg.DeploymentID, HostURL: cfg.HostURL, ReceiptToken: cfg.ReceiptToken, ServiceToken: cfg.ServiceToken, JWTSecret: cfg.JWTSecret, AllowedOrigins: cfg.AllowedOrigins})
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.devices.Register(s.mux)
	}
	s.wireAdmin()
	if s.agentPeer == nil {
		s.mux.HandleFunc("GET "+browserPath, s.acceptBrowser)
	}
	s.mux.HandleFunc("GET "+publishPath, s.acceptPublisher)
	s.mux.HandleFunc("GET /internal/v1/route", s.describeRoute)
	s.mux.HandleFunc("POST /internal/v1/revoke", s.revoke)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if s.ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	s.connections.Add(1)
	go s.reapLoop()
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Close includes hijacked WebSocket connections which net/http's Shutdown
// does not wait for. A canceled service never accepts additional connections.
func (s *Server) Close() error {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.connections.Wait()
	if s.agentPeer != nil {
		s.agentPeer.Close()
	}
	if s.devicePeer != nil {
		s.devicePeer.Close()
	}
	if s.devices != nil {
		return s.devices.Close()
	}
	return nil
}

func (s *Server) accept(w http.ResponseWriter, r *http.Request, handler func(context.Context, *websocket.Conn)) {
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	s.connections.Add(1)
	s.mu.Unlock()
	defer s.connections.Done()

	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: s.cfg.AllowedOrigins})
	if err != nil {
		return
	}
	defer ws.CloseNow()
	handler(s.ctx, ws)
}

func (s *Server) acceptBrowser(w http.ResponseWriter, r *http.Request) {
	// Native clients may omit Origin. For browsers with an explicit allowlist,
	// compare the complete origin, even when Host matches a reverse proxy.
	if origin := r.Header.Get("Origin"); origin != "" && len(s.cfg.AllowedOrigins) > 0 &&
		!slices.ContainsFunc(s.cfg.AllowedOrigins, func(v string) bool { return strings.EqualFold(v, origin) }) {
		http.Error(w, "origin not permitted", http.StatusForbidden)
		return
	}
	token := r.URL.Query().Get("token")
	// Do not propagate the handshake credential to downstream code.
	r.URL.RawQuery = ""
	r.RequestURI = r.URL.Path
	s.accept(w, r, func(ctx context.Context, ws *websocket.Conn) {
		principal, ok := s.authClaims(token)
		if !ok && s.cfg.AdminToken != "" {
			principal, ok = s.observer(token)
		}
		if !ok {
			_ = ws.Close(4401, "auth_failed")
			return
		}
		s.runBrowser(ctx, ws, principal)
	})
}

func (s *Server) authUser(token string) (string, bool) {
	c, ok := s.authClaims(token)
	return c.Subject, ok
}

type userClaims struct {
	jwt.RegisteredClaims
	Scope       string `json:"scope"`
	OperationID string `json:"operationId"`
}

func (s *Server) authClaims(token string) (userClaims, bool) {
	if token == "" || len(token) > 4096 {
		return userClaims{}, false
	}
	claims := &userClaims{}
	_, err := jwt.ParseWithClaims(token, claims, func(*jwt.Token) (any, error) { return []byte(s.cfg.JWTSecret), nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(ticketIssuer), jwt.WithAudience(ticketAudience),
		jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	if err != nil || claims.IssuedAt == nil || !claims.ExpiresAt.After(claims.IssuedAt.Time) ||
		claims.ExpiresAt.Sub(claims.IssuedAt.Time) > 5*time.Minute || !validID(claims.Subject) {
		return userClaims{}, false
	}
	if len(claims.Audience) != 1 || (claims.Scope != "" || claims.OperationID != "") && (!validID(claims.Scope) || !validID(claims.OperationID)) {
		return userClaims{}, false
	}
	return *claims, true
}

func (s *Server) acceptPublisher(w http.ResponseWriter, r *http.Request) {
	expected := "Bearer " + s.cfg.ServiceToken
	if r.Header.Get("Origin") != "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(expected)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	s.accept(w, r, s.runPublisher)
}

func validID(id string) bool {
	return id != "" && len(id) <= 256 && !strings.ContainsAny(id, " \n\t\r\x00")
}

func (s *Server) reapLoop() {
	defer s.connections.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case t := <-ticker.C:
			s.reap(t)
		}
	}
}

func (s *Server) reap(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, op := range s.ops {
		if op.publisher != nil || now.Before(op.expires) {
			continue
		}
		s.lifecycle(op, "gone")
		for b := range s.subscribers[id] {
			s.unsub(b, id)
		}
		s.totalKeys -= len(op.seen)
		s.replay.forget(op)
		for _, p := range op.projections {
			s.replay.forget(p)
		}
		delete(s.ops, id)
	}
}
