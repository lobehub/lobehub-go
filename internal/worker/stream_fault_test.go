package worker

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// slowHost streams an answer in several frames and can fail authorization
// refreshes or grants while that answer is still being produced.
type slowHost struct {
	*planHost
	frames   int
	calls    []*v1.ToolCall // proposed by the first answer
	gap      time.Duration
	sync     func(n int32) (*v1.SyncResponse, error)
	claim    func(n int32) error
	syncs    atomic.Int32
	claims   atomic.Int32
	started  chan struct{}
	attempts atomic.Int32
}

func newSlowHost(t *testing.T, scenario string) (*slowHost, *Service, func(uint64)) {
	t.Helper()
	s := &slowHost{frames: 12, gap: 100 * time.Millisecond, started: make(chan struct{})}
	h, svc, send := newPlanHost(t, scenario, func(h *planHost) testEndpoints {
		s.planHost = h
		return s
	})
	h.syncHook = func() (*v1.SyncResponse, error) {
		if s.sync == nil {
			return nil, nil
		}
		return s.sync(s.syncs.Add(1))
	}
	svc.cfg.renewal = 150 * time.Millisecond
	return s, svc, send
}

func (h *slowHost) StreamModel(ctx context.Context, r *connect.Request[v1.StreamModelRequest], s *connect.ServerStream[v1.StreamModelResponse]) error {
	q := r.Msg
	h.mu.Lock()
	h.input = append(h.input, q)
	h.mu.Unlock()
	if h.attempts.Add(1) == 1 {
		close(h.started)
	}
	for i := range h.frames {
		out := &v1.StreamModelResponse{Seq: uint64(i + 1), AttemptId: q.AttemptId, TextDelta: "x"}
		if i == h.frames-1 {
			out.Complete, out.FinishReason = true, "stop"
			out.Evidence = &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}
			if q.IterationNo == 1 && len(h.calls) > 0 {
				out.ToolCalls, out.FinishReason = h.calls, "tool_calls"
			}
		}
		if err := s.Send(out); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(h.gap):
		}
	}
	return nil
}

func (h *slowHost) Claim(ctx context.Context, r *connect.Request[v1.ClaimRequest]) (*connect.Response[v1.ClaimResponse], error) {
	if h.claim != nil {
		if err := h.claim(h.claims.Add(1)); err != nil {
			return nil, err
		}
	}
	return h.planHost.Claim(ctx, r)
}

func (h *slowHost) result(t *testing.T) *v1.ModelResult {
	t.Helper()
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.submitted[len(h.submitted)-1].GetResult()
}

func TestAnswerSurvivesFailedAuthorizationRefresh(t *testing.T) {
	h, _, send := newSlowHost(t, "refresh")
	h.sync = func(n int32) (*v1.SyncResponse, error) {
		if n <= 2 {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("host restarting"))
		}
		return nil, nil
	}
	send(1)
	result := h.result(t)
	if result.ErrorMessage != "" || result.FinishReason != "stop" || result.OutputText != strings.Repeat("x", h.frames) || len(result.Runs) != 1 {
		t.Fatal("refresh failure interrupted the answer", result.FinishReason, result.OutputText)
	}
	if h.attempts.Load() != 1 || h.syncs.Load() < 3 {
		t.Fatal("refresh was not retried during the answer", h.attempts.Load(), h.syncs.Load())
	}
}

func TestConfirmedRevocationStillStopsAnswer(t *testing.T) {
	for name, reply := range map[string]func() (*v1.SyncResponse, error){
		"denied": func() (*v1.SyncResponse, error) {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("REVOKED"))
		},
		"revoked": func() (*v1.SyncResponse, error) { return &v1.SyncResponse{Revoked: true}, nil },
		"deleted": func() (*v1.SyncResponse, error) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("gone"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, s, send := newSlowHost(t, "revoke")
			h.frames = 100
			h.sync = func(int32) (*v1.SyncResponse, error) { return reply() }
			send(1)
			await(t, h.started)
			waitPhase(t, s, "rejected")
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.submitted) != 0 {
				t.Fatal("committed after revocation")
			}
		})
	}
}

func approvedPrior(turn string, version uint64) *v1.Action {
	p := &v1.Proposal{ActionId: "prior-a", DispatchId: "prior-d", OwnerTurn: turn, OriginTurn: "prior",
		Call: &v1.ToolCall{Name: "lookup", Id: "old-call", ArgumentsJson: "{}"}, ArgsDigest: sum([]byte("{}")),
		Target: "test", DefinitionVersion: version, IterationNo: 1, AttemptId: "old-attempt", DeadlineMs: time.Now().Add(time.Hour).UnixMilli()}
	return &v1.Action{Proposal: p, Version: 2, Status: "approved", Executor: "adapter"}
}

func (h *slowHost) deliver(a *v1.Action, send func(uint64)) {
	h.mu.Lock()
	h.action = proto.CloneOf(a)
	h.commands = append(h.commands, &v1.Command{Seq: uint64(len(h.commands) + 2), CommandId: "approve-" + a.Proposal.ActionId, Kind: "decision", Action: a})
	seq := uint64(len(h.commands) + 1)
	h.mu.Unlock()
	send(seq)
}

func TestAnswerSurvivesFailedToolStart(t *testing.T) {
	h, _, send := newSlowHost(t, "start-tool")
	h.claim = func(n int32) error {
		if n == 1 {
			return connect.NewError(connect.CodeUnavailable, errors.New("host restarting"))
		}
		return nil
	}
	send(1)
	await(t, h.started)
	h.deliver(approvedPrior("op1", 7), send)
	result := h.result(t)
	if result.ErrorMessage != "" || len(result.Runs) != 2 || result.Runs[0].Response.Content != strings.Repeat("x", h.frames) || result.Runs[0].ErrorClass != "" {
		t.Fatal("tool start failure interrupted the answer", result.FinishReason, len(result.Runs))
	}
	if h.invoked != 1 || len(result.Runs[1].Inputs) != 1 || result.Runs[1].Inputs[0].Content != "Tool update for lookup (old-call): ok" {
		t.Fatal("approved tool was not started again", h.invoked, result.Runs[1].Inputs)
	}
}

func TestAnswerSurvivesLostFirstOutputMarker(t *testing.T) {
	h, s, send := newSlowHost(t, "marker")
	fault := &failCommands{op: "first"}
	s.store.db.AddHook(fault)
	fault.broken.Store(true)
	send(1)
	await(t, h.started)
	for end := time.Now().Add(5 * time.Second); fault.failed.Load() == 0 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	fault.broken.Store(false)
	result := h.result(t)
	if fault.failed.Load() == 0 || result.ErrorMessage != "" || result.OutputText != strings.Repeat("x", h.frames) {
		t.Fatal("lost marker interrupted the answer", fault.failed.Load(), result.FinishReason, result.OutputText)
	}
}
