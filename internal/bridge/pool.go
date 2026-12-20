// Package bridge connects the Go Gateway to explicitly selected gateway
// modules. A pool is scoped to one service identity and route revision. No
// peers or user connections are opened until a live request needs one.
package bridge

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	path           = "/internal/loop/v1/ws"
	handshakeLimit = 6 * time.Second
	responseLimit  = 35 * time.Second
	maxFrame       = 1 << 20
	maxPeers       = 4096
	maxConcurrent  = 32
)

type Config struct {
	Role       string
	URL, Token string
	Version    uint64
	Idle       time.Duration
}

type Pool struct {
	cfg       Config
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	wg        sync.WaitGroup
	peers     map[key]*peer
	forwarded atomic.Uint64
}

type key struct{ target, scope string }

type peer struct {
	key        key
	writers    sync.Map // original open request id -> context.CancelFunc
	refs       int
	idle       *time.Timer
	generation uint64
	dial       sync.Mutex
	current    *socket
}

type socket struct {
	link    *peer
	ws      *websocket.Conn
	cap     int
	window  int
	mu      sync.Mutex
	pending map[string]chan reply
	bytes   int
	done    chan struct{}
}

type Stream struct {
	pool     *Pool
	peer     *peer
	id       string
	instance string
	openID   string
	epoch    uint64
	mu       sync.Mutex
	seq      uint64
	closed   bool
}

type frame struct {
	Type     string `json:"type"`
	ID       string `json:"id"`
	StreamID string `json:"streamId"`
	Instance string `json:"instance"`
	Epoch    uint64 `json:"epoch"`
	Seq      uint64 `json:"seq"`
	Payload  any    `json:"payload"`
}

type reply struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Seq     uint64          `json:"seq"`
	Code    string          `json:"code"`
	Payload json.RawMessage `json:"payload"`
}

var (
	ErrUnavailable = errors.New("bridge unavailable")
	ErrBusy        = errors.New("bridge backpressure")
	ErrProtocol    = errors.New("invalid bridge response")
	ErrAuth        = errors.New("bridge authorization rejected")
)

func New(cfg Config) (*Pool, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || len(cfg.Token) < 32 || strings.TrimSpace(cfg.Token) != cfg.Token ||
		cfg.Version == 0 || cfg.Version > 1<<53-1 || (cfg.Role != "agent" && cfg.Role != "device") {
		return nil, errors.New("bridge requires a service token, role, route version and WSS endpoint")
	}
	local := u.Hostname() == "127.0.0.1" || u.Hostname() == "::1" || u.Hostname() == "localhost"
	if u.Scheme != "wss" && (!local || u.Scheme != "ws") {
		return nil, errors.New("non-local bridge requires wss")
	}
	if cfg.Idle == 0 {
		cfg.Idle = 5 * time.Second
	}
	if cfg.Idle < 0 || cfg.Idle > time.Minute {
		return nil, errors.New("bridge idle must be at most one minute")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{cfg: cfg, ctx: ctx, cancel: cancel, peers: map[key]*peer{}}, nil
}

func (p *Pool) Version() uint64 { return p.cfg.Version }

func (p *Pool) Stats() (uint64, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return uint64(len(p.peers)), p.forwarded.Load()
}

func (p *Pool) Close() {
	p.mu.Lock()
	p.cancel()
	old := p.peers
	p.peers = map[key]*peer{}
	for _, peer := range old {
		if peer.idle != nil {
			peer.idle.Stop()
		}
	}
	p.mu.Unlock()
	for _, peer := range old {
		peer.shutdown()
	}
	p.wg.Wait()
}

func (p *Pool) Acquire(target, scope, streamID string, epoch uint64) (*Stream, error) {
	if target == "" || len(target) > 300 || scope == "" || len(scope) > 256 || streamID == "" || len(streamID) > 256 || epoch == 0 || epoch > 1<<53-1 {
		return nil, ErrProtocol
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	k := key{target, scope}
	link := p.peers[k]
	if link == nil {
		if len(p.peers) >= maxPeers {
			return nil, ErrBusy
		}
		link = &peer{key: k}
		p.peers[k] = link
	}
	if link.refs >= maxConcurrent {
		return nil, ErrBusy
	}
	link.generation++
	if link.idle != nil {
		link.idle.Stop()
		link.idle = nil
	}
	link.refs++
	return &Stream{pool: p, peer: link, id: streamID, instance: rand.Text(), epoch: epoch}, nil
}

// WatchPublisher lets an agent authority reject a previously acknowledged
// open after another gateway takes over. Old peers can ignore the opt-in.
// The cancellation affects only the matching upstream publishing operation.
func (s *Stream) WatchPublisher(stop context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.seq != 0 || s.openID != "" || stop == nil || s.pool.cfg.Role != "agent" {
		return
	}
	s.openID = rand.Text()
	s.peer.writers.Store(s.openID, stop)
}

// Release never starts a background dial. Only the last stream arms the idle
// timer. Reuse invalidates an old timer even after its callback has started.
func (s *Stream) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.openID != "" {
		s.peer.writers.Delete(s.openID)
	}
	p, link := s.pool, s.peer
	p.mu.Lock()
	defer p.mu.Unlock()
	link.refs--
	if link.refs != 0 || p.ctx.Err() != nil {
		return
	}
	generation := link.generation
	link.idle = time.AfterFunc(p.cfg.Idle, func() {
		p.mu.Lock()
		if p.peers[link.key] != link || link.generation != generation || link.refs != 0 {
			p.mu.Unlock()
			return
		}
		delete(p.peers, link.key)
		p.mu.Unlock()
		link.shutdown()
	})
}

func (link *peer) shutdown() {
	link.dial.Lock()
	defer link.dial.Unlock()
	if link.current != nil {
		link.current.fail()
		link.current = nil
	}
}

func (link *peer) connect(ctx context.Context, p *Pool) (*socket, error) {
	link.dial.Lock()
	defer link.dial.Unlock()
	if p.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	if link.current != nil {
		select {
		case <-link.current.done:
			link.current = nil
		default:
			return link.current, nil
		}
	}
	u, _ := url.Parse(p.cfg.URL)
	u.Path = strings.TrimRight(u.Path, "/") + path
	u.RawQuery = url.Values{"target": {link.key.target}, "scope": {link.key.scope}, "routeVersion": {strconv.FormatUint(p.cfg.Version, 10)}, "protocol": {"1"}}.Encode()
	if p.cfg.Role == "agent" {
		u.RawQuery += "&retire=1"
	}
	dial, cancel := context.WithTimeout(ctx, handshakeLimit)
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()
	ws, res, err := websocket.Dial(dial, u.String(), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + p.cfg.Token}},
		HTTPClient: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	})
	if err != nil {
		if res != nil {
			if res.StatusCode == 401 || res.StatusCode == 403 {
				return nil, ErrAuth
			}
			if res.StatusCode >= 300 && res.StatusCode < 500 {
				return nil, ErrProtocol
			}
		}
		return nil, ErrUnavailable
	}
	ws.SetReadLimit(maxFrame)
	var hello struct {
		Type, Role                 string
		Protocol, RouteVersion     uint64
		MaxFrameBytes, WindowBytes int
	}
	if wsjson.Read(dial, ws, &hello) != nil || hello.Type != "hello" || hello.Role != p.cfg.Role || hello.Protocol != 1 || hello.RouteVersion != p.cfg.Version ||
		hello.MaxFrameBytes < 1024 || hello.WindowBytes < hello.MaxFrameBytes {
		ws.CloseNow()
		return nil, ErrProtocol
	}
	c := &socket{ws: ws, cap: min(hello.MaxFrameBytes, maxFrame), window: min(4*maxFrame, hello.WindowBytes), pending: map[string]chan reply{}, done: make(chan struct{})}
	c.link = link
	p.mu.Lock()
	if p.ctx.Err() != nil {
		p.mu.Unlock()
		ws.CloseNow()
		return nil, ErrUnavailable
	}
	p.wg.Go(func() { c.read(p.ctx) })
	link.current = c
	p.mu.Unlock()
	return c, nil
}

func (c *socket) fail() {
	c.mu.Lock()
	select {
	case <-c.done:
		c.mu.Unlock()
		return
	default:
		close(c.done)
	}
	c.mu.Unlock()
	_ = c.ws.CloseNow()
}

func (c *socket) read(ctx context.Context) {
	defer c.fail()
	for {
		var ack reply
		if wsjson.Read(ctx, c.ws, &ack) != nil {
			return
		}
		if ack.Type == "reject" && ack.Code == "stale_publisher" && ack.Seq == 1 {
			if stop, ok := c.link.writers.LoadAndDelete(ack.ID); ok {
				stop.(context.CancelFunc)()
			}
		}
		c.mu.Lock()
		if ch := c.pending[ack.ID]; ch != nil {
			select {
			case ch <- ack:
			default:
			}
		}
		c.mu.Unlock()
	}
}

func (c *socket) exchange(ctx context.Context, id string, raw []byte) (reply, error) {
	ch := make(chan reply, 1)
	c.mu.Lock()
	if len(raw) > c.cap || c.bytes+len(raw) > c.window || len(c.pending) >= maxConcurrent {
		c.mu.Unlock()
		return reply{}, ErrBusy
	}
	c.bytes += len(raw)
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.pending, id); c.bytes -= len(raw); c.mu.Unlock() }()
	// A caller cancelling while waiting for another stream's reply must not
	// abort its socket. Bound network writes independently.
	write, cancel := context.WithTimeout(context.WithoutCancel(ctx), handshakeLimit)
	defer cancel()
	if ctx.Err() != nil {
		return reply{}, ctx.Err()
	}
	if err := c.ws.Write(write, websocket.MessageText, raw); err != nil {
		c.fail()
		return reply{}, ErrUnavailable
	}
	timer := time.NewTimer(responseLimit)
	defer timer.Stop()
	select {
	case a := <-ch:
		return a, nil
	case <-ctx.Done():
		return reply{}, ctx.Err()
	case <-timer.C:
		return reply{}, context.DeadlineExceeded
	case <-c.done:
		return reply{}, ErrUnavailable
	}
}

// Call retries only a lost transport with the same request ID and bytes.
// Logical rejection, authorization failure and an uncertain timeout never
// switch to another route. Each stream has its own contiguous sequence.
func (s *Stream) Call(ctx context.Context, kind string, payload, out any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrUnavailable
	}
	request := frame{kind, rand.Text(), s.id, s.instance, s.epoch, s.seq + 1, payload}
	if kind == "open" && request.Seq == 1 && s.openID != "" {
		request.ID = s.openID
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	for range 2 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		socket, err := s.peer.connect(ctx, s.pool)
		if err != nil {
			if errors.Is(err, ErrUnavailable) {
				continue
			}
			return err
		}
		ack, err := socket.exchange(ctx, request.ID, raw)
		if errors.Is(err, ErrUnavailable) {
			continue
		}
		if err != nil {
			return err
		}
		if ack.Type == "reject" {
			return fmt.Errorf("bridge rejected %s: %.64s", kind, ack.Code)
		}
		if ack.Type != "ack" || ack.Seq != request.Seq {
			return ErrProtocol
		}
		if out != nil && json.Unmarshal(ack.Payload, out) != nil {
			return ErrProtocol
		}
		s.seq = ack.Seq
		s.pool.forwarded.Add(1)
		return nil
	}
	return ErrUnavailable
}
