package worker

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// A finite set of public provider/protocol classes. Never expose model names,
// customer-defined providers, route references, or authorization fingerprints.
func usageLabels(scope usageScope, cold bool) string {
	provider, protocol, start := "other", "other", "continued"
	switch scope.provider {
	case "openai", "anthropic", "google", "azure", "bedrock", "vertexai", "deepseek", "openrouter", "lobehub":
		provider = scope.provider
	}
	switch scope.protocol {
	case "chatCompletion", "responses", "model-runtime", "anthropic", "gemini":
		protocol = scope.protocol
	}
	if cold {
		start = "first"
	}
	return `provider="` + provider + `",protocol="` + protocol + `",position="` + start + `"`
}

type usageMetrics struct {
	mu     sync.Mutex
	totals map[string]usageTotals
}

func (m *usageMetrics) observe(scope usageScope, cold bool, actual *v1.TokenUsage, prediction, observedOutput uint64, comparable bool) {
	labels := usageLabels(scope, cold)
	m.mu.Lock()
	if m.totals == nil {
		m.totals = make(map[string]usageTotals)
	}
	v := m.totals[labels]
	v.add(actual, prediction, observedOutput, comparable)
	m.totals[labels] = v
	m.mu.Unlock()
}

// Divide the sum of cache_read_tokens by cache_read_input_tokens, not by
// all input. Reporting coverage is cache_read_reports / requests. A zero
// denominator is unknown. No traffic under a label produces no series.
func (m *usageMetrics) write(b *strings.Builder) {
	m.mu.Lock()
	snapshot := maps.Clone(m.totals)
	m.mu.Unlock()
	if len(snapshot) == 0 {
		return
	}
	keys := slices.Sorted(maps.Keys(snapshot))
	counter := func(name string, get func(usageTotals) uint64) {
		fmt.Fprintf(b, "# TYPE loop_worker_usage_%s_total counter\n", name)
		for _, k := range keys {
			fmt.Fprintf(b, "loop_worker_usage_%s_total{%s} %d\n", name, k, get(snapshot[k]))
		}
	}
	counter("requests", func(s usageTotals) uint64 { return s.requests })
	counter("input_reports", func(s usageTotals) uint64 { return s.inputReports })
	counter("input_tokens", func(s usageTotals) uint64 { return s.inputTokens })
	counter("estimated_input_tokens", func(s usageTotals) uint64 { return s.estimatedInputTokens })
	counter("cache_read_reports", func(s usageTotals) uint64 { return s.readReports })
	counter("cache_read_tokens", func(s usageTotals) uint64 { return s.readTokens })
	counter("cache_read_input_tokens", func(s usageTotals) uint64 { return s.readInputTokens })
	counter("cache_read_unpaired_reports", func(s usageTotals) uint64 { return s.unpairedReadReports })
	counter("cache_read_unpaired_tokens", func(s usageTotals) uint64 { return s.unpairedReadTokens })
	counter("cache_write_reports", func(s usageTotals) uint64 { return s.writeReports })
	counter("cache_write_tokens", func(s usageTotals) uint64 { return s.writeTokens })
	counter("output_reports", func(s usageTotals) uint64 { return s.outputReports })
	counter("output_tokens", func(s usageTotals) uint64 { return s.outputTokens })
	counter("estimated_output_reports", func(s usageTotals) uint64 { return s.estimatedOutputReports })
	counter("estimated_output_tokens", func(s usageTotals) uint64 { return s.estimatedOutputTokens })
	counter("cost_reports", func(s usageTotals) uint64 { return s.costReports })
	counter("cost_micros", func(s usageTotals) uint64 { return s.costMicros })
	counter("prediction_samples", func(s usageTotals) uint64 { return s.predictionSamples })
	counter("prediction_absolute_error_tokens", func(s usageTotals) uint64 { return s.predictionError })
}
