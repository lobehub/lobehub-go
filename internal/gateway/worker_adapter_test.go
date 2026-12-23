package gateway

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

// Count real peer-side HTTP sockets separately from the execution process.
// Neither fixture can receive traffic from an idle window or device.
type loadEndpoint struct {
	url   string
	mu    sync.Mutex
	state map[net.Conn]http.ConnState
}

func (e *loadEndpoint) serve(t *testing.T, h http.Handler) {
	e.state = make(map[net.Conn]http.ConnState)
	s := httptest.NewUnstartedServer(h)
	s.Config.ConnState = func(c net.Conn, state http.ConnState) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if state == http.StateClosed {
			delete(e.state, c)
		} else {
			e.state[c] = state
		}
	}
	s.Start()
	t.Cleanup(s.Close)
	e.url = s.URL
}
func (e *loadEndpoint) count() (active, idle, fresh int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, v := range e.state {
		switch v {
		case http.StateNew:
			fresh++
		case http.StateIdle:
			idle++
		default:
			active++
		}
	}
	return
}

type loadHost struct {
	rpc.UnimplementedLeaseServiceHandler
	rpc.UnimplementedAdapterServiceHandler
	host, adapter               loadEndpoint
	token                       string
	sent, finish                chan struct{}
	acquired, models, committed atomic.Int32
}

func newLoadHost(t *testing.T) *loadHost {
	h := &loadHost{token: rand.Text() + rand.Text(), sent: make(chan struct{}, 4), finish: make(chan struct{}, 4)}
	_, turns := rpc.NewLeaseServiceHandler(h)
	_, model := rpc.NewAdapterServiceHandler(h)
	h.host.serve(t, turns)
	h.adapter.serve(t, model)
	return h
}
func loadPlan() *v1.Plan {
	return &v1.Plan{Generation: 1, Route: &v1.Route{Provider: "test", Model: "synthetic", Capabilities: []string{"text"}, ContextWindow: 8192}, Budget: &v1.Budget{MaxRuns: 1}, Versions: &v1.Versions{Route: 1}}
}
func (h *loadHost) Acquire(_ context.Context, q *connect.Request[v1.AcquireRequest]) (*connect.Response[v1.AcquireResponse], error) {
	if q.Header().Get("Authorization") != "Bearer "+h.token {
		return nil, errors.New("denied")
	}
	h.acquired.Add(1)
	return connect.NewResponse(&v1.AcquireResponse{
		TurnId: q.Msg.TurnId, OperationId: q.Msg.TurnId, UserId: "active", AgentId: "agent", TopicId: q.Msg.TurnId, UserMessageId: "u", AssistantMessageId: "a", Epoch: q.Msg.Epoch, Plan: loadPlan(), HistoryRev: 1, AcceptedSeq: 1, Model: "synthetic", Provider: "test",
		Messages: []*v1.ModelMessage{{Role: "user", Content: "test"}},
	}), nil
}
func (h *loadHost) StreamModel(ctx context.Context, q *connect.Request[v1.StreamModelRequest], out *connect.ServerStream[v1.StreamModelResponse]) error {
	if q.Header().Get("Authorization") != "Bearer "+h.token {
		return errors.New("denied")
	}
	h.models.Add(1)
	for i := range 25 {
		if err := out.Send(&v1.StreamModelResponse{Seq: uint64(i + 1), AttemptId: q.Msg.AttemptId, TextDelta: "x"}); err != nil {
			return err
		}
	}
	select {
	case h.sent <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-h.finish:
	case <-ctx.Done():
		return ctx.Err()
	}
	return out.Send(&v1.StreamModelResponse{Seq: 26, AttemptId: q.Msg.AttemptId, Complete: true, FinishReason: "stop"})
}
func (h *loadHost) Commit(_ context.Context, q *connect.Request[v1.CommitRequest]) (*connect.Response[v1.CommitResponse], error) {
	if q.Header().Get("Authorization") != "Bearer "+h.token || q.Msg.GetResult().GetOutputText() != strings.Repeat("x", 25) {
		return nil, errors.New("invalid commit")
	}
	h.committed.Add(1)
	return connect.NewResponse(&v1.CommitResponse{CommittedRevision: 2, FinalEventId: "final"}), nil
}

func (h *loadHost) start(t *testing.T, client rpc.DispatchServiceClient) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	for range 4 {
		q := connect.NewRequest(&v1.LaunchRequest{Digest: rand.Text(), Plan: loadPlan(), Wake: &v1.WakeRequest{TurnId: "op_go_" + rand.Text(), EventId: rand.Text(), Generation: 1, AcceptedSeq: 1, Kind: "start"}})
		q.Header().Set("Authorization", "Bearer "+h.token)
		if _, err := client.Start(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		select {
		case <-h.sent:
		case <-ctx.Done():
			t.Fatal("incomplete streams", ctx.Err())
		}
	}
}
