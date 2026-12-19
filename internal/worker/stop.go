package worker

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

var errUserStop = errors.New("turn stopped by owner")

// The host durably records the stop before signaling. It can retry on any
// process: only the owner of this exact acquisition can acknowledge it.
// Do not enqueue a new job on a duplicate or a stale control frame.
func (s *Service) stopStream(q *v1.WakeRequest) (*connect.Response[v1.WakeResponse], error) {
	if q.TurnId == "" || len(q.TurnId) > 256 || q.AcceptedSeq != 1 || q.Generation != 1 || len(q.EventId) > 512 || !strings.HasPrefix(q.EventId, q.TurnId+":stop:") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid stop request"))
	}
	cancel, ok := s.streamStops.Load(q.EventId)
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("attempt not active here"))
	}
	cancel.(context.CancelCauseFunc)(errUserStop)
	return connect.NewResponse(&v1.WakeResponse{AcceptedSeq: q.AcceptedSeq}), nil
}

// Cancel only the adapter RPC. Keep the parent context alive until both
// the partial output and final accounting have been committed.
func (s *Service) cancellableStream(ctx context.Context, j *job, turn *v1.AcquireResponse, pub *gateway.Publisher) *v1.ModelResult {
	child, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	key := j.Turn + ":stop:" + j.ClaimID
	s.streamStops.Store(key, cancel)
	defer s.streamStops.Delete(key)
	result := s.stream(child, j, turn, pub)
	if errors.Is(context.Cause(child), errUserStop) {
		result.FinishReason = "stopped"
		result.ErrorMessage = ""
	}
	return result
}
