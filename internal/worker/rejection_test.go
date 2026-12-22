package worker

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type rejectedStream struct {
	*planHost
	mode string
}

func (h *rejectedStream) StreamModel(ctx context.Context, req *connect.Request[v1.StreamModelRequest], stream *connect.ServerStream[v1.StreamModelResponse]) error {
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
	f := rejection(q, "unsupported_feature", "rejected")
	f.Seq, f.AttemptId, f.FinishReason = 1, q.AttemptId, "error"
	switch h.mode {
	case "unbound":
		f.Evidence.Digest = ""
	case "incomplete":
		f.Complete = false
	case "dispatched":
		f.Evidence.Disposition, f.Evidence.DispatchedAtMs = "not_sent", 1
	case "upstream":
		f.Evidence.Disposition, f.Evidence.UpstreamId = "not_sent", "observed"
	case "finish":
		f.FinishReason = "stop"
	case "proposal", "accepted", "unrelated":
		prior := &v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 1}
		switch h.mode {
		case "proposal":
			prior.ToolCalls = []*v1.ToolCall{fakeCall("proposal")}
		case "accepted":
			prior.Evidence = &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}
		case "unrelated":
			prior.Evidence, f.Evidence = f.Evidence, nil
		}
		if err := stream.Send(prior); err != nil {
			return err
		}
		f.Seq++
	case "valid":
		f.Evidence.DispatchedAtMs, f.Evidence.UpstreamId = 1, "refusal"
	}
	if err := stream.Send(f); err != nil {
		return err
	}
	switch h.mode {
	case "late":
		return stream.Send(&v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 2, Usage: &v1.TokenUsage{InputTokens: proto.Uint64(0)}})
	case "late-pair":
		for i, report := range []*v1.TokenUsage{
			{InputTokens: proto.Uint64(7), EvidenceVersion: 1},
			{OutputTokens: proto.Uint64(4), EvidenceVersion: 2},
			{InputTokens: proto.Uint64(0), EvidenceVersion: 1},
		} {
			if err := stream.Send(&v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: uint64(2 + i), Usage: report}); err != nil {
				return err
			}
		}
	case "after":
		return stream.Send(&v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 2, Complete: true, TextDelta: "late"})
	case "broken":
		return connect.NewError(connect.CodeUnavailable, errors.New("incomplete response"))
	}
	return nil
}

func TestRetryRequiresBoundFinalRejection(t *testing.T) {
	for _, mode := range []string{"valid", "unbound", "incomplete", "dispatched", "upstream", "finish", "proposal", "accepted", "unrelated", "late", "late-pair", "after", "broken"} {
		t.Run(mode, func(t *testing.T) {
			h, _, wake := newPlanHost(t, "rejection", func(host *planHost) testEndpoints { return &rejectedStream{host, mode} })
			h.plan.TracePolicy = "off"
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			result := h.submitted[0].GetResult()
			if len(result.Runs) != 1 || h.grants != 0 || h.invoked != 0 {
				t.Fatal("unexpected action or iteration")
			}
			if mode == "valid" {
				if len(h.input) != 2 || result.FinishReason != "stop" || len(h.input[1].Plan.Tools) > 0 {
					t.Fatal("a bound rejection should allow one retry")
				}
				return
			}
			if len(h.input) != 1 || result.FinishReason != "error" {
				t.Fatal("ambiguous rejection led to a second dispatch or false success", len(h.input))
			}
			if mode == "late" && (result.Runs[0].Usage == nil || result.Runs[0].Usage.InputTokens == nil) {
				t.Fatal("late usage was discarded")
			}
			if mode == "late-pair" && (result.Runs[0].Usage.GetInputTokens() != 7 || result.Runs[0].Usage.GetOutputTokens() != 4) {
				t.Fatal("late counters were lost or stale data overwrote a measurement")
			}
		})
	}
}
