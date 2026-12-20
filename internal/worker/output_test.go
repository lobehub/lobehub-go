package worker

import (
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestUsageOnlyTotalAndPartialCache(t *testing.T) {
	h, svc, wake := newPlanHost(t, "estimate")
	h.provider = func(_ int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		return &v1.StreamModelResponse{
			TextDelta: "abcdefgh", ReasoningDelta: "xyz!", Complete: true, FinishReason: "stop",
			Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Protocol: "responses", Disposition: "sent"},
			Usage:    &v1.TokenUsage{Source: "provider", TotalTokens: proto.Uint64(101), CacheRead: proto.Uint64(23)},
		}
	}
	wake(1)
	await(t, h.done)
	h.mu.Lock()
	defer h.mu.Unlock()
	result := h.submitted[0].GetResult()
	if result.Usage.GetTotalTokens() != 101 || result.Usage.InputTokens != nil || result.Usage.OutputTokens != nil {
		t.Fatal("estimates cannot enter billing")
	}
	var panel struct {
		Usage        map[string]any
		UsageSummary map[string]any
	}
	if err := json.Unmarshal([]byte(result.ContextJson), &panel); err != nil {
		t.Fatal(err)
	}
	if panel.Usage["estimatedOutputTokens"] != float64(3) || panel.Usage["outputTokens"] != nil || panel.Usage["totalTokens"] != float64(101) {
		t.Fatal("mixed estimates and measurements", panel.Usage)
	}
	u := panel.UsageSummary
	if u["readReports"] != float64(0) || u["readInputTokens"] != nil || u["hitRate"] != nil || u["unpairedReadReports"] != float64(1) || u["unpairedReadTokens"] != float64(23) || u["estimatedOutputReports"] != float64(1) || u["estimatedOutputTokens"] != float64(3) || u["outputTokens"] != nil {
		t.Fatal("missing data was reported as zero or used in a hit rate", u)
	}
	var b strings.Builder
	svc.metrics.usage.write(&b)
	for _, key := range []string{"cache_read_unpaired_tokens", "estimated_output_tokens", "estimated_output_reports"} {
		if !strings.Contains(b.String(), "loop_worker_usage_"+key+"_total{") {
			t.Error("missing metric", key)
		}
	}
}

func TestExplicitOutputZeroWinsOverAnObservedBlock(t *testing.T) {
	var totals usageTotals
	totals.add(&v1.TokenUsage{OutputTokens: proto.Uint64(0), CacheRead: proto.Uint64(0)}, 40, 3, false)
	summary := totals.panel()
	if summary["unpairedReadTokens"] != uint64(0) || summary["outputTokens"] != uint64(0) || summary["outputReports"] != uint64(1) || summary["hitRate"] != nil || summary["estimatedOutputTokens"] != nil {
		t.Fatal("zero and absence were conflated", summary)
	}
}
