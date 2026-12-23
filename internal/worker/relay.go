package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/lobehub/lobehub-go/internal/gateway"
)

const (
	firstOpenTimeout = 2 * time.Second
	reopenDelay      = 250 * time.Millisecond
	reopenDelayMax   = 15 * time.Second
)

var errOffline = errors.New("live channel offline")

// publisher is the live channel as seen by projections.
type publisher interface {
	Publish(ctx context.Context, eventID string, event json.RawMessage) error
}

type outbound struct {
	id   string
	body json.RawMessage
}

// relay keeps the turn's live channel separate from its execution. While the
// gateway is away, publications fail immediately and one goroutine keeps
// reconnecting. Only the turn goroutine calls its methods, so a new connection
// takes effect at a point where the turn can resume its cursors.
type relay struct {
	dial   func(context.Context) (*gateway.Publisher, error)
	ctx    context.Context
	cancel context.CancelFunc
	conn   *gateway.Publisher
	ready  chan *gateway.Publisher
	fails  int
	start  *outbound // latest stream start without an acknowledgement
}

func (s *Service) relay(ctx context.Context, j *job) *relay {
	// The registration is fixed for one execution epoch.
	reg := j.registration()
	r := &relay{ready: make(chan *gateway.Publisher, 1), dial: func(ctx context.Context) (*gateway.Publisher, error) { return s.publisher(ctx, reg) }}
	r.ctx, r.cancel = context.WithCancel(ctx)
	return r
}

// connect opens the live channel without making the turn wait for a gateway
// that is down.
func (t *turn) connect(ctx context.Context) *relay {
	r := t.relay(ctx, t.j)
	first, cancel := context.WithTimeout(ctx, firstOpenTimeout)
	defer cancel()
	conn, err := r.dial(first)
	if err != nil {
		r.reconnect()
		return r
	}
	r.conn = conn
	return r
}

func (r *relay) online() bool { return r != nil && r.conn != nil }

// reopened carries a connection that replaces a lost one.
func (r *relay) reopened() <-chan *gateway.Publisher {
	if r == nil {
		return nil
	}
	return r.ready
}

func (r *relay) reconnect() {
	delay := min(reopenDelay<<min(r.fails, 6), reopenDelayMax)
	r.fails++
	go func() {
		for {
			timer := time.NewTimer(delay)
			select {
			case <-r.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			conn, err := r.dial(r.ctx)
			if err == nil {
				select {
				case <-r.ctx.Done():
					_ = conn.Close()
				case r.ready <- conn:
				}
				return
			}
			delay = min(delay*2, reopenDelayMax)
		}
	}()
}

func (r *relay) Publish(ctx context.Context, id string, event json.RawMessage) error {
	return r.send(func(p *gateway.Publisher) error { return p.Publish(ctx, id, event) })
}

func (r *relay) End(ctx context.Context, id string, event json.RawMessage) error {
	return r.send(func(p *gateway.Publisher) error { return p.End(ctx, id, event) })
}

func (r *relay) send(publish func(*gateway.Publisher) error) error {
	if !r.online() {
		return errOffline
	}
	err := publish(r.conn)
	if err == nil {
		r.fails = 0
		return nil
	}
	// The gateway closes the socket after a refusal, and an exchange with an
	// unknown outcome cannot be continued on the same one.
	_ = r.conn.Close()
	r.conn = nil
	r.reconnect()
	return err
}

func (r *relay) close() {
	if r == nil {
		return
	}
	r.cancel()
	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
	}
	select {
	case conn := <-r.ready:
		_ = conn.Close()
	default:
	}
}

// relive switches the turn to a new connection. Observers missed the events
// published meanwhile; the next status makes them read the current snapshot.
func (t *turn) relive(ctx context.Context, conn *gateway.Publisher) {
	r := t.pub
	r.conn = conn
	t.resumeViews()
	t.view.status(ctx, r, t.j, t.view.currentStatus())
	if start := r.start; start != nil {
		t.publishStart(ctx, start)
	}
}

func (t *turn) resumeLive(ctx context.Context) {
	select {
	case conn := <-t.pub.reopened():
		t.relive(ctx, conn)
	default:
	}
}

func (t *turn) publishStart(ctx context.Context, start *outbound) {
	t.pub.start = start
	if err := t.pub.Publish(ctx, start.id, start.body); err == nil || errors.Is(err, gateway.ErrRejected) {
		t.pub.start = nil
	}
}

// textStream sends visible text in order. An event with an unknown outcome is
// repeated byte for byte before anything that follows it.
type textStream struct {
	*turn
	last    time.Time
	sent    int
	chunk   uint64
	pending *outbound
	end     int
}

func (w *textStream) flush(ctx context.Context, text string) {
	j := w.j
	if j.Scope == "visitor" || w.accessLost != nil {
		return
	}
	for w.pending != nil || w.sent < len(text) {
		if !w.pub.online() {
			return
		}
		if w.pending == nil {
			end := min(len(text), w.sent+maxChunkBytes)
			for end < len(text) && !utf8.RuneStart(text[end]) {
				end--
			}
			w.chunk++
			w.end = end
			w.pending = &outbound{fmt.Sprintf("%s-%d", j.Attempt, w.chunk), event(j, "stream_chunk", map[string]any{"attemptId": j.Attempt, "textOffset": w.sent, "chunkType": "text", "content": text[w.sent:end], "messageId": j.Assistant}, time.Now().UnixMilli())}
		}
		if err := w.pub.Publish(ctx, w.pending.id, w.pending.body); err != nil && !errors.Is(err, gateway.ErrRejected) {
			return
		}
		w.sent, w.pending, w.last = w.end, nil, time.Now()
	}
}
