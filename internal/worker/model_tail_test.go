package worker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type modelTailHost struct {
	*planHost
	mode string
}

func (h *modelTailHost) StreamModel(ctx context.Context, req *connect.Request[v1.StreamModelRequest], stream *connect.ServerStream[v1.StreamModelResponse]) error {
	h.mu.Lock()
	first := len(h.input) == 0
	if first {
		h.input = append(h.input, req.Msg)
	}
	h.mu.Unlock()
	if !first {
		return h.planHost.StreamModel(ctx, req, stream)
	}
	q := req.Msg
	f := &v1.StreamModelResponse{TextDelta: "reply", Complete: true, FinishReason: "stop", Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
	if strings.HasPrefix(h.mode, "tool-") {
		f = makeCalls(q, fakeCall("read"))
	}
	switch h.mode {
	case "failed", "error-reason":
		f.FinishReason = "error"
		if h.mode == "failed" {
			f.ErrorMessage = "failed"
		}
	case "stop", "refusal-timeout":
		f = rejection(q, "unsupported_feature", "rejected")
	}
	f.Seq, f.AttemptId = 1, q.AttemptId
	if err := stream.Send(f); err != nil {
		return err
	}
	close(h.first)
	late := &v1.StreamModelResponse{Seq: 2, AttemptId: q.AttemptId}
	switch h.mode {
	case "tool-proof":
		late.Evidence = &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "not_sent", ErrorClass: "unsupported_feature"}
	case "tool-signature":
		late.ReasoningSignature = "late"
	case "tool-patch":
		late.ToolCalls = []*v1.ToolCall{fakeCall("updated")}
	case "tool-broken":
		return connect.NewError(connect.CodeUnavailable, errors.New("stream lost"))
	case "tool-timeout", "refusal-timeout", "text-timeout", "stop":
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return connect.NewError(connect.CodeUnavailable, errors.New("worker did not close its model stream"))
		}
	default:
		for _, usage := range []*v1.TokenUsage{
			{InputTokens: proto.Uint64(8), EvidenceVersion: 1},
			{OutputTokens: proto.Uint64(4), EvidenceVersion: 2},
			{InputTokens: proto.Uint64(0), EvidenceVersion: 1},
		} {
			late.Usage = usage
			if err := stream.Send(late); err != nil {
				return err
			}
			late.Seq++
		}
		return nil
	}
	return stream.Send(late)
}

func TestModelTail(t *testing.T) {
	for _, mode := range []string{"failed", "error-reason", "tool-ok", "tool-proof", "tool-signature", "tool-patch", "tool-broken", "tool-timeout", "text-timeout", "refusal-timeout", "stop"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			h, _, wake := newPlanHost(t, "trailer", func(ph *planHost) testEndpoints { return &modelTailHost{ph, mode} })
			h.plan.TracePolicy = "off"
			wake(1)
			await(t, h.first)
			start := time.Now()
			if mode == "stop" {
				h.mu.Lock()
				h.commands = append(h.commands, &v1.Command{Kind: "stop", CommandId: "tail", Seq: 2})
				h.mu.Unlock()
				wake(2)
			}
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			out := h.submitted[0].GetResult()
			if elapsed := time.Since(start); elapsed > 4*time.Second || mode == "stop" && elapsed > time.Second {
				t.Fatal("late frame held the turn open", elapsed)
			}
			if len(out.Runs) == 0 {
				t.Fatal("initial attempt missing")
			}
			if mode == "failed" || mode == "tool-ok" || mode == "error-reason" {
				usage := out.Runs[0].Usage
				if usage.GetInputTokens() != 8 || usage.GetOutputTokens() != 4 {
					t.Fatal("late usage was dropped or applied twice")
				}
			}
			if mode == "tool-ok" {
				if h.invoked != 1 || h.grants != 1 || len(h.input) != 2 || out.FinishReason != "stop" {
					t.Fatal("trailing usage changed a confirmed execution")
				}
				return
			}
			want := "error"
			if mode == "text-timeout" {
				want = "stop"
			}
			if mode == "stop" {
				want = "stopped"
			}
			if h.action != nil || h.invoked != 0 || h.grants != 0 || len(h.input) != 1 || len(out.Runs) != 1 || len(out.Runs[0].Response.GetToolCalls()) != 0 || out.FinishReason != want {
				t.Fatalf("reason=%s, requests=%d, grants=%d, proposed=%d", out.FinishReason, len(h.input), h.grants, len(out.Runs[0].Response.GetToolCalls()))
			}
		})
	}
}
