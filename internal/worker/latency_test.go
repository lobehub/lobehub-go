package worker

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// This fixture accepts one call per iteration. The normal planHost checks
// one claim, one invocation and the immutable receipt for each active call.
type sequentialToolFixture struct{ *planHost }

func (h sequentialToolFixture) Register(_ context.Context, request *connect.Request[v1.RegisterRequest]) (*connect.Response[v1.RegisterResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := request.Msg.Proposals[0]
	if len(request.Msg.Proposals) != 1 || int(p.IterationNo) != len(h.commands)+1 ||
		h.action != nil && (h.grants != 1 || h.invoked != 1 || h.action.Status != "completed" || h.action.Proposal.DispatchId == p.DispatchId) {
		h.t.Error("previous action did not finish exactly once")
	}
	h.grants, h.invoked = 0, 0
	h.action = &v1.Action{Proposal: p, Executor: "adapter", Status: "approved", Version: 1, WaitInTurn: true}
	return connect.NewResponse(&v1.RegisterResponse{Actions: []*v1.Action{proto.CloneOf(h.action)}}), nil
}

type latencySamples struct{ first, tail, total []time.Duration }

func percentile(samples []time.Duration, percent int) float64 {
	values := slices.Clone(samples)
	slices.Sort(values)
	return float64(values[(len(values)*percent+99)/100-1]) / float64(time.Millisecond)
}

// Cold, isolated turns use real Redis, gateway, worker and local Connect
// transports. Both provider and host endpoints are deterministic fakes.
// Measurements end at Commit, before publication or S3 work. Run without
// instrumentation when collecting local comparison figures.
func TestSequentialToolLatency(t *testing.T) {
	if os.Getenv("LOOP_TEST_TOOL_TIMING") != "1" {
		t.Skip("set LOOP_TEST_TOOL_TIMING=1 to collect short-turn timings")
	}
	const warm, samples = 4, 32
	var observed [6]latencySamples
	modes := []string{"off", "full"}
	for trial := 0; trial < warm+samples; trial++ {
		for i := range observed {
			index := (i + trial) % len(observed)
			recording, tools := modes[index/3], index%3
			ok := t.Run(fmt.Sprintf("%02d/%s/tools=%d", trial, recording, tools), func(t *testing.T) {
				h, s, run := newPlanHost(t, "latency", func(h *planHost) testEndpoints { return sequentialToolFixture{h} })
				h.plan.TracePolicy = recording
				var firstAt, lastAt time.Time
				h.provider = func(n int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
					h.mu.Lock()
					defer h.mu.Unlock()
					lastAt = time.Now()
					if n == 1 {
						firstAt = lastAt
					}
					if n > tools {
						return nil
					}
					call := &v1.ToolCall{Name: "lookup", Id: fmt.Sprintf("call-%d", n), ArgumentsJson: fmt.Sprintf(`{"n":%d}`, n)}
					return &v1.StreamModelResponse{Complete: true, FinishReason: "tool_calls", ToolCalls: []*v1.ToolCall{call},
						Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "sent"}}
				}
				start := time.Now()
				run(1)
				await(t, h.done)
				end := time.Now()
				waitPhase(t, s, "done")
				h.mu.Lock()
				defer h.mu.Unlock()
				result := h.submitted[0].GetResult()
				if len(h.commands) != tools || len(h.input) != tools+1 || len(result.Runs) != tools+1 || result.OutputText != "answer" ||
					tools > 0 && (h.grants != 1 || h.invoked != 1 || h.action.Status != "completed") {
					t.Fatal("wrong execution count", len(h.commands), len(h.input), result.FinishReason)
				}
				want := 0
				if recording == "full" {
					want = 1 + tools*2
				}
				if len(h.archive.steps(t, "op1")) != want {
					t.Fatal("incorrect trace workload")
				}
				if trial >= warm {
					set := &observed[index]
					set.first = append(set.first, firstAt.Sub(start))
					set.tail = append(set.tail, end.Sub(lastAt))
					set.total = append(set.total, end.Sub(start))
				}
			})
			if !ok {
				return
			}
		}
	}
	for index, set := range observed {
		t.Logf("trace=%s tools=%d N=%d firstP50/P95ms=%.3f/%.3f tailP50/P95ms=%.3f/%.3f commitP50/P95ms=%.3f/%.3f",
			modes[index/3], index%3, len(set.total),
			percentile(set.first, 50), percentile(set.first, 95), percentile(set.tail, 50), percentile(set.tail, 95), percentile(set.total, 50), percentile(set.total, 95))
	}
}
