package worker

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	"google.golang.org/protobuf/proto"
)

func usageCase() (*v1.StreamModelRequest, *v1.ContextEstimate) {
	return &v1.StreamModelRequest{Model: "private-model", Provider: "openai", Plan: &v1.Plan{Generation: 1, Versions: &v1.Versions{Policy: 1}, Route: &v1.Route{RouteRef: "private-route", AuthorizationRef: "private-scope", Protocol: "chatCompletion"}}},
		&v1.ContextEstimate{Estimator: "test", Input: 100, Compression: "none", Sections: []*v1.ContextSection{{Id: "history", Tokens: 100}}}
}

func TestUsageReadCoverageAndWeightedHitRate(t *testing.T) {
	req, e := usageCase()
	var u turnUsage
	var metrics usageMetrics
	record := func(value *v1.TokenUsage) { u.record(req, &v1.RunRecord{Usage: value}, nil, e, 0, &metrics) }
	record(nil)
	if data := u.totals.panel(); data["inputTokens"] != nil || data["readTokens"] != nil || data["costMicros"] != nil || data["hitRate"] != nil {
		t.Fatal("missing data was converted to zero", data)
	}
	record(&v1.TokenUsage{Source: "estimated", InputTokens: proto.Uint64(1234), CostMicros: proto.Uint64(123)})
	record(&v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(800)})
	record(&v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(10), CacheRead: proto.Uint64(0), CacheWrite: proto.Uint64(4), CostMicros: proto.Uint64(0)})
	record(&v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(90), CacheRead: proto.Uint64(75)})
	// Incomplete or impossible pairs never enter either side of the fraction.
	record(&v1.TokenUsage{CacheRead: proto.Uint64(1)})
	record(&v1.TokenUsage{InputTokens: proto.Uint64(10), CacheRead: proto.Uint64(11)})
	data := u.totals.panel()
	for key, n := range map[string]uint64{"requests": 7, "readReports": 2, "readInputTokens": 100, "readTokens": 75, "writeReports": 1, "writeTokens": 4, "inputReports": 4, "inputTokens": 910, "costMicros": 0, "costReports": 1, "estimatedInputTokens": 300} {
		if data[key] != n {
			t.Fatalf("%s expected %d got %v", key, n, data[key])
		}
	}
	if data["hitRate"] != 0.75 {
		t.Fatal("unweighted or missing-as-zero", data)
	}
	if data["unpairedReadReports"] != uint64(1) || data["unpairedReadTokens"] != uint64(1) || data["estimatedOutputTokens"] != nil {
		t.Fatal("unpaired or missing observations", data)
	}
	var b strings.Builder
	metrics.write(&b)
	for _, want := range []string{
		`loop_worker_usage_requests_total{provider="openai",protocol="chatCompletion",position="first"} 1`,
		`loop_worker_usage_requests_total{provider="openai",protocol="chatCompletion",position="continued"} 6`,
		`loop_worker_usage_cache_read_reports_total{provider="openai",protocol="chatCompletion",position="continued"} 2`,
		`loop_worker_usage_cache_read_input_tokens_total{provider="openai",protocol="chatCompletion",position="continued"} 100`,
	} {
		if !strings.Contains(b.String(), want) {
			t.Error(want)
		}
	}
	if strings.Contains(b.String(), "private-") {
		t.Fatal("scope in metric labels")
	}
}

func TestUsageRejectedRetryThroughCommitAndTrace(t *testing.T) {
	h, worker, wake := newPlanHost(t, "usage")
	h.plan.Route.AuthorizationRef = "auth"
	h.provider = func(i int, q *v1.StreamModelRequest) *v1.StreamModelResponse {
		if i == 1 {
			return rejection(q, "unsupported_feature", "rejected")
		}
		return &v1.StreamModelResponse{TextDelta: "done", Complete: true, FinishReason: "stop",
			Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Protocol: "responses", Disposition: "sent"},
			Usage: &v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(100), CacheRead: proto.Uint64(65), CacheWrite: proto.Uint64(5),
				OutputTokens: proto.Uint64(7), TotalTokens: proto.Uint64(107), CostMicros: proto.Uint64(82)},
		}
	}
	wake(1)
	await(t, h.done)
	h.awaitDiagnostics(t)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.traces) != 2 || len(h.submitted) != 1 {
		t.Fatalf("invalid commit or trace count %d / %d", len(h.submitted), len(h.traces))
	}
	var panel struct {
		UsageSummary struct {
			Requests, ReadReports, ReadTokens, ReadInputTokens, WriteTokens, CostMicros int
			HitRate                                                                     float64
		}
	}
	result := h.submitted[0].GetResult()
	if err := json.Unmarshal([]byte(result.ContextJson), &panel); err != nil {
		t.Fatal(err)
	}
	s := panel.UsageSummary
	if s.Requests != 1 || s.ReadReports != 1 || s.ReadTokens != 65 || s.ReadInputTokens != 100 || s.WriteTokens != 5 || s.CostMicros != 82 || s.HitRate != 0.65 {
		t.Fatal(s)
	}
	if loop.Counted(result.Usage) != 107 {
		t.Fatal("cache subitems counted twice")
	}
	for i, trace := range h.traces {
		var step struct {
			TotalCost   *float64
			TotalTokens *uint64
			InputTokens *uint64
		}
		if err := json.Unmarshal(trace.Payload, &step); err != nil || step.TotalCost == nil || step.TotalTokens == nil {
			t.Fatal("legacy archive totals missing")
		}
		hasReceipt := strings.Contains(string(trace.Payload), `"inputCachedTokens":65`)
		if (step.InputTokens != nil) != (i == 1) || hasReceipt != (i == 1) {
			t.Fatal("receipt associated with rejected attempt")
		}
	}
	var b strings.Builder
	worker.metrics.usage.write(&b)
	if strings.Count(b.String(), "loop_worker_usage_requests_total{") != 1 || !strings.Contains(b.String(), `loop_worker_usage_cache_read_tokens_total{provider="other",protocol="responses",position="first"} 65`) {
		t.Fatal("wrong measured attempt count")
	}
}

func TestCalibrationHoldoutAndInvalidation(t *testing.T) {
	for _, change := range []string{"route", "auth", "protocol", "policy", "generation", "model", "provider", "tokenizer", "media", "tool", "compaction", "failure"} {
		t.Run(change, func(t *testing.T) {
			req, e := usageCase()
			var u turnUsage
			var metrics usageMetrics
			run := &v1.RunRecord{Usage: &v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(150)}}
			ev := &v1.RequestEvidence{Protocol: "chatCompletion"}
			for range 4 {
				u.record(req, run, ev, e, 0, &metrics)
				if u.prediction["factor"] != nil || u.prediction["prediction"] != uint64(100) {
					t.Fatal("leaked current truth")
				}
			}
			u.record(req, &v1.RunRecord{}, ev, e, 0, &metrics)
			if u.prediction["prediction"] != uint64(150) || u.prediction["factor"] != 1.5 || u.prediction["samples"] != 4 || math.Abs(u.prediction["p95RelativeError"].(float64)-1.0/3) > 1e-9 || u.prediction["signedMedian"].(float64) >= 0 {
				t.Fatal("held-out rolling prediction", u.prediction)
			}
			switch change {
			case "route":
				req.Plan.Route.RouteRef = "b"
			case "auth":
				req.Plan.Route.AuthorizationRef = "other"
			case "protocol":
				ev.Protocol = "responses"
			case "policy":
				req.Plan.Versions.Policy++
			case "generation":
				req.Plan.Generation++
			case "model":
				req.Model = "other"
			case "provider":
				req.Provider = "other"
			case "tokenizer":
				e.Estimator = "new"
			case "media":
				e.Media = 1
			case "tool":
				e.Sections[0].Id = "calls"
			case "compaction":
				e.Compression = "summarized"
			case "failure":
				run.ErrorClass = "error"
			}
			u.record(req, run, ev, e, 0, &metrics)
			if u.prediction["factor"] != nil {
				t.Fatalf("crossed incompatible boundary: %v", u.prediction)
			}
			req, e = usageCase()
			u.record(req, &v1.RunRecord{}, nil, e, 0, &metrics)
			if u.prediction["factor"] != nil || u.prediction["samples"] != 0 {
				t.Fatal("restored old calibration", u.prediction)
			}
		})
	}
}

func TestReportedZeroAndLateReceipt(t *testing.T) {
	req, e := usageCase()
	var u turnUsage
	var metrics usageMetrics
	estimated := &v1.TokenUsage{Source: "estimated", InputTokens: proto.Uint64(100), CostMicros: proto.Uint64(300), CacheRead: proto.Uint64(60), EvidenceVersion: 1}
	actual := &v1.TokenUsage{Source: "provider", InputTokens: proto.Uint64(0), CacheRead: proto.Uint64(0), EvidenceVersion: 2}
	merged := loop.MergeUsage(loop.MergeUsage(estimated, actual), actual)
	if merged.CostMicros != nil || merged.GetInputTokens() != 0 {
		t.Fatal("estimate relabelled as reported")
	}
	run := &v1.RunRecord{Usage: merged}
	u.record(req, run, nil, e, 0, &metrics)
	if data := u.totals.panel(); data["readReports"] != uint64(1) || data["readTokens"] != uint64(0) || data["hitRate"] != nil {
		t.Fatal("wrong zero denominator", data)
	}
	u.record(req, &v1.RunRecord{}, nil, e, 0, &metrics)
	if u.prediction["absoluteErrorAtZero"] != float64(100) || u.prediction["samples"] != 0 {
		t.Fatal(u.prediction)
	}
	for range calibrationSize + 5 {
		u.record(req, &v1.RunRecord{Usage: &v1.TokenUsage{InputTokens: proto.Uint64(101)}}, nil, e, 0, &metrics)
	}
	if u.prediction["samples"] != calibrationSize {
		t.Fatal("unbounded window")
	}
}

func TestTraceUsageCompatibility(t *testing.T) {
	for _, u := range []*v1.TokenUsage{nil, {Source: "estimated", InputTokens: proto.Uint64(1)}, {Source: "provider", CacheRead: proto.Uint64(0), CacheWrite: proto.Uint64(3), InputTokens: proto.Uint64(9), OutputTokens: proto.Uint64(0), UsageJson: proto.String("private-details")}} {
		fields := map[string]any{}
		traceUsage(fields, &v1.RunRecord{Usage: u})
		raw, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		if strings.Contains(text, "totalCost") || strings.Contains(text, "private-details") {
			t.Fatal(text)
		}
		if u.GetSource() == "provider" {
			for _, want := range []string{`"type":"llm_result"`, `"inputCachedTokens":0`, `"inputWriteCacheTokens":3`, `"totalInputTokens":9`, `"outputTokens":0`} {
				if !strings.Contains(text, want) {
					t.Error(want)
				}
			}
		} else if strings.Contains(text, "inputTokens") || strings.Contains(text, "llm_result") {
			t.Fatal(text)
		}
	}
}

func TestUsageMetricCardinalityAndConcurrentScrape(t *testing.T) {
	m := usageMetrics{}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			scope := usageScope{provider: "private" + string(rune('a'+i)), protocol: "private-wire"}
			for range 250 {
				m.observe(scope, false, &v1.TokenUsage{}, 100, 0, true)
			}
		})
	}
	for range 20 {
		m.write(&strings.Builder{})
	}
	wg.Wait()
	var b strings.Builder
	m.write(&b)
	if len(m.totals) != 1 || strings.Contains(b.String(), "private") || !strings.Contains(b.String(), `loop_worker_usage_requests_total{provider="other",protocol="other",position="continued"} 2000`) {
		t.Fatal("invalid cardinality or totals")
	}
}
