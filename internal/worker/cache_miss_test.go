package worker

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

type missAdapter struct {
	*planHost
	mode string
}

func (m *missAdapter) StreamModel(ctx context.Context, req *connect.Request[v1.StreamModelRequest], stream *connect.ServerStream[v1.StreamModelResponse]) error {
	q := req.Msg
	if q.BaseDigest == "" {
		return m.planHost.StreamModel(ctx, req, stream)
	}
	m.mu.Lock()
	m.input = append(m.input, q)
	m.mu.Unlock()
	f := &v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 1, Complete: true, Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "not_sent", ErrorClass: "cache_miss"}}
	switch m.mode {
	case "wrong":
		f.Evidence.Digest = "unrelated"
	case "unbound":
		f.Evidence.Digest = ""
	case "dispatched":
		f.Evidence.DispatchedAtMs = 1
	case "partial":
		f.TextDelta = "unexpected"
	case "usage":
		f.Usage = &v1.TokenUsage{InputTokens: proto.Uint64(0)}
	case "post-usage":
		if err := stream.Send(&v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 1, Usage: &v1.TokenUsage{InputTokens: proto.Uint64(7), EvidenceVersion: 1}}); err != nil {
			return err
		}
		f.Seq = 2
		f.Usage = &v1.TokenUsage{OutputTokens: proto.Uint64(4), EvidenceVersion: 2}
	case "tool":
		f.ToolCalls = []*v1.ToolCall{{Name: "lookup", Id: "other", ArgumentsJson: "{}"}}
	}
	if err := stream.Send(f); err != nil {
		return err
	}
	switch m.mode {
	case "late":
		return stream.Send(&v1.StreamModelResponse{AttemptId: q.AttemptId, Seq: 2, Usage: &v1.TokenUsage{InputTokens: proto.Uint64(8)}})
	case "broken":
		return connect.NewError(connect.CodeUnavailable, errors.New("incomplete response"))
	}
	return nil
}

func TestCacheMissRequiresIsolatedProof(t *testing.T) {
	for _, mode := range []string{"valid", "wrong", "unbound", "dispatched", "partial", "usage", "tool", "late", "broken", "post-usage"} {
		t.Run(mode, func(t *testing.T) {
			h, worker, wake := newPlanHost(t, "tool")
			_, handler := rpc.NewAdapterServiceHandler(&missAdapter{h, mode})
			server := httptest.NewServer(handler)
			defer server.Close()
			worker.adapter = rpc.NewAdapterServiceClient(server.Client(), server.URL)
			wake(1)
			await(t, h.done)
			h.mu.Lock()
			defer h.mu.Unlock()
			runs := h.submitted[0].GetResult().Runs
			if h.invoked != 1 || h.grants != 1 || len(runs) != 2 || len(h.input) < 2 || h.input[1].BaseDigest == "" {
				t.Fatal("expected a tool exchange followed by one compact request")
			}
			if mode == "valid" {
				if len(h.input) != 3 || h.input[2].BaseDigest != "" || h.input[1].PlanDigest != h.input[2].PlanDigest || h.input[1].AttemptId != h.input[2].AttemptId || runs[1].ErrorClass != "" {
					t.Fatal("a verified miss must expand only this same attempt")
				}
			} else if len(h.input) != 2 || runs[1].ErrorClass == "" || len(runs[1].Response.ToolCalls) != 0 {
				t.Fatal("ambiguous miss caused a replay or proposal", len(h.input))
			}
			if mode == "late" || mode == "usage" {
				usage := runs[1].Usage
				if usage == nil || usage.InputTokens == nil || mode == "late" && usage.GetInputTokens() != 8 {
					t.Fatal("lost a reported input count")
				}
			}
			if mode == "post-usage" && (runs[1].Usage.GetInputTokens() != 7 || runs[1].Usage.GetOutputTokens() != 4) {
				t.Fatal("a contradictory late miss erased a measured counter")
			}
		})
	}
}
