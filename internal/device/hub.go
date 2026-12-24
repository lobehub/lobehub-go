package device

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"

	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"

	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/ledger"
)

const (
	issuer           = "urn:lobehub:loop"
	deviceAudience   = issuer + ":device"
	terminalAudience = issuer + ":terminal"
	lease            = 120 * time.Second
	maxSessions      = 32768
	maxPending       = 4096
)

type Config struct {
	RouteVersion                                                                     uint64
	CheckpointRedisURL, DeploymentID, HostURL, JWTSecret, ServiceToken, ReceiptToken string
	AllowedOrigins                                                                   []string
}

type Stats struct{ Devices, Terminals, Dispatches, Receipts uint64 }

type Hub struct {
	cfg                  Config
	db                   *redis.Client
	turns                *ledger.Ledger
	http                 *http.Client
	ctx                  context.Context
	cancel               context.CancelFunc
	wg                   sync.WaitGroup
	mu                   sync.Mutex
	online               connections
	native               map[string]*session
	pending              map[pendingDispatch]*dispatchWait
	late                 chan struct{}
	terminals            map[string]*terminal
	dispatches, receipts atomic.Uint64
}

// Different devices may legitimately contain equal dispatch IDs.
// Route synchronous results with the authenticated socket's full identity.
type pendingDispatch struct {
	Target
	Epoch uint64
	ID    string
}

// A cancel can race the first socket write after the journal reservation.
// Serialize just that write against stop, without holding the hub lock.
type dispatchWait struct {
	sendMu  sync.Mutex
	stopped bool
	result  chan Result
}

func (w *dispatchWait) deliver(send func() bool) bool {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	return !w.stopped && send()
}

func (w *dispatchWait) finish(result Result) {
	select {
	case w.result <- result:
	default:
	}
}

func (w *dispatchWait) stop(result Result) {
	w.sendMu.Lock()
	w.stopped = true
	w.sendMu.Unlock()
	w.finish(result)
}

func (h *Hub) current(s *session, renew bool) bool {
	return s != nil && s.ctx.Err() == nil && h.sessionCurrent(s, renew)
}

type session struct {
	Info
	link      link
	id        string
	ctx       context.Context
	cancel    context.CancelFunc
	socket    *websocket.Conn
	until     time.Time
	queue     []task
	serial    uint64
	signal    chan struct{}
	listening bool
}

type claims struct {
	jwt.RegisteredClaims
	DeviceID    string `json:"deviceId"`
	WorkspaceID string `json:"workspaceId"`
	TerminalID  string `json:"terminalId"`
	Access      string `json:"access"`
}

func (c claims) target() Target {
	return Target{UserID: c.Subject, DeviceID: c.DeviceID, WorkspaceID: c.WorkspaceID}
}

func (h *Hub) verify(token, aud string) (claims, bool) {
	var c claims
	if len(token) == 0 || len(token) > 4096 {
		return c, false
	}
	_, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return []byte(h.cfg.JWTSecret), nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(issuer), jwt.WithAudience(aud), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	return c, err == nil && len(c.Audience) == 1 && c.IssuedAt != nil && c.ExpiresAt.After(c.IssuedAt.Time) && c.ExpiresAt.Sub(c.IssuedAt.Time) <= 5*time.Minute && c.target().valid()
}

func New(cfg Config) (*Hub, error) {
	cfg.RouteVersion = 1
	u, err := url.Parse(cfg.HostURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("device host base URL required")
	}
	keys := []string{cfg.ServiceToken, cfg.ReceiptToken, cfg.JWTSecret}
	for i, key := range keys {
		if len(key) < 32 || strings.TrimSpace(key) != key || slices.Contains(keys[:i], key) {
			return nil, errors.New("configure distinct gateway, device receipt and JWT secrets of at least 32 bytes")
		}
	}
	db, err := durable.Open(cfg.CheckpointRedisURL, cfg.DeploymentID, 32)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &Hub{cfg: cfg, db: db, ctx: ctx, cancel: cancel, http: &http.Client{CheckRedirect: noRedirect, Timeout: handshakeTimeout},
		online: make(connections), native: make(map[string]*session), pending: make(map[pendingDispatch]*dispatchWait), terminals: make(map[string]*terminal)}
	h.turns = ledger.New(db, ledger.Config{Deployment: cfg.DeploymentID})
	h.late = make(chan struct{}, 1)
	h.wg.Go(h.deliverLate)
	h.wg.Go(h.reap)
	return h, nil
}

func (h *Hub) Register(m *http.ServeMux) {
	routes := map[string]http.HandlerFunc{
		"GET /ws":                              h.connect,
		"GET " + rpcPath:                       h.serveWorker,
		"POST " + presencePath:                 h.presence,
		"POST /loop/v1/devices/{id}/sessions":  h.newSession,
		"GET /loop/v1/devices/{id}/tasks":      h.nativeTasks,
		"POST /loop/v1/devices/{id}/heartbeat": h.nativeHeartbeat,
		"POST /loop/v1/devices/{id}/progress":  h.nativeProgress,
		"POST /loop/v1/devices/{id}/receipt":   h.nativeReceipt,
		"POST /api/exec/open":                  h.openTerminal,
		"GET /loop/v1/terminals/{id}":          h.attachTerminal,
	}
	for route, handler := range routes {
		m.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			h.mu.Lock()
			if h.ctx.Err() != nil {
				h.mu.Unlock()
				http.Error(w, "draining", 503)
				return
			}
			h.wg.Add(1)
			h.mu.Unlock()
			defer h.wg.Done()
			w.Header().Set("Cache-Control", "no-store")
			if origin := r.Header.Get("Origin"); origin != "" && !slices.Contains(h.cfg.AllowedOrigins, origin) {
				http.Error(w, "forbidden", 403)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, maxWire)
			if r.Method == "POST" {
				_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(handshakeTimeout))
			}
			handler(w, r)
		})
	}
}

func (h *Hub) Close() error {
	h.mu.Lock()
	h.cancel()
	h.mu.Unlock()
	h.wg.Wait()
	h.http.CloseIdleConnections()
	return h.db.Close()
}

func (h *Hub) RedisConnections() (total, idle uint64) {
	if h.db == nil {
		return 0, 0
	}
	p := h.db.PoolStats()
	return uint64(p.TotalConns + p.PubSubStats.Active), uint64(p.IdleConns)
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Stats{uint64(h.online.count()), uint64(len(h.terminals)), h.dispatches.Load(), h.receipts.Load()}
}

func (h *Hub) Devices() []Info {
	h.mu.Lock()
	defer h.mu.Unlock()
	all := make([]Info, 0, len(h.online))
	for _, sessions := range h.online {
		for _, s := range sessions {
			item := s.Info
			item.Capabilities = nil
			all = append(all, item)
		}
	}
	return all
}

func (h *Hub) register(t Target, ws *websocket.Conn, platform string, capabilities json.RawMessage, from link) (*session, error) {
	from = from.of(t)
	if len(capabilities) > 16384 || len(platform) > 64 {
		return nil, errors.New("oversize capabilities")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	old := h.online[t][from.ID]
	if h.ctx.Err() != nil || old == nil && h.online.count() >= maxSessions {
		return nil, errors.New("session limit")
	}
	epoch, err := h.sessionEpoch(t, from)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(h.ctx)
	s := &session{Info: Info{Target: t, RouteVersion: h.cfg.RouteVersion, Online: true, SessionEpoch: epoch, Platform: platform, ConnectedAt: time.Now().UnixMilli(), CapabilitiesHash: digest(capabilities), Capabilities: capabilities}, link: from,
		id: rand.Text(), ctx: ctx, cancel: cancel, socket: ws, until: time.Now().Add(lease)}
	if old != nil {
		h.remove(old)
		if old.socket != nil {
			// The existing CLI treats this reason as a permanent takeover.
			h.wg.Go(func() { _ = old.socket.Close(websocket.StatusNormalClosure, "Replaced by new connection") })
		}
	}
	h.online.add(s)
	if ws == nil {
		h.native[s.id] = s
		s.signal = make(chan struct{}, 1)
	}
	return s, nil
}

func (h *Hub) remove(s *session) {
	if !h.online.has(s) {
		return
	}
	h.online.remove(s)
	delete(h.native, s.id)
	s.cancel()
	for _, term := range h.terminals {
		if term.device == s {
			h.endTerminal(term)
		}
	}
}

func (h *Hub) reap() {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case now := <-tick.C:
			h.mu.Lock()
			for _, s := range h.native {
				if now.After(s.until) {
					h.remove(s)
				}
			}
			for _, t := range h.terminals {
				if now.After(t.until) {
					h.endTerminal(t)
				}
			}
			h.mu.Unlock()

		}
	}
}

func authenticated(r *http.Request, token string) bool {
	return token != "" && subtle.ConstantTimeCompare([]byte("Bearer "+token), []byte(r.Header.Get("Authorization"))) == 1
}

func bearer(r *http.Request) string {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return token
}

func answer(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
