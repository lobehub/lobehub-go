package worker

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type outageHost struct {
	*slowHost
	code  connect.Code
	calls atomic.Int32
}

func (h *outageHost) StreamModel(ctx context.Context, r *connect.Request[v1.StreamModelRequest], s *connect.ServerStream[v1.StreamModelResponse]) error {
	if h.calls.Add(1) == 1 {
		return connect.NewError(h.code, errors.New("adapter lost"))
	}
	return h.slowHost.StreamModel(ctx, r, s)
}

// A host restart breaks the model stream and the control calls together.
func TestAnswerRetriedAcrossHostRestart(t *testing.T) {
	for name, code := range map[string]connect.Code{"lost": connect.CodeUnavailable, "refused": connect.CodeFailedPrecondition} {
		t.Run(name, func(t *testing.T) {
			var o *outageHost
			h := &slowHost{frames: 3, started: make(chan struct{})}
			ph, s, send := newPlanHost(t, "restart", func(p *planHost) testEndpoints {
				h.planHost = p
				o = &outageHost{slowHost: h, code: code}
				return o
			})
			var down atomic.Int32
			ph.syncHook = func() (*v1.SyncResponse, error) {
				if down.Add(1) <= 1 {
					return nil, connect.NewError(connect.CodeUnavailable, errors.New("host restarting"))
				}
				return nil, nil
			}
			// The authorization check falls into the pause before the retry.
			s.cfg.renewal = 500 * time.Millisecond
			send(1)
			result := h.result(t)
			if code == connect.CodeFailedPrecondition {
				if o.calls.Load() != 1 || result.FinishReason != "error" {
					t.Fatal("retried a definite refusal", o.calls.Load(), result.FinishReason)
				}
				return
			}
			if result.FinishReason != "stop" || result.OutputText != strings.Repeat("x", 3) || len(result.Runs) != 1 {
				t.Fatal("host restart ended the turn", result.FinishReason, result.OutputText)
			}
		})
	}
}
