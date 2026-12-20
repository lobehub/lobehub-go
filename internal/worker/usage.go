package worker

import (
	"math"
	"slices"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

// The worker receives cumulative snapshots. Count only the merged tail of
// one accepted physical attempt. Cache reads and writes are parts of the
// input, never additions to total consumption. Billing stays on the host.
type usageTotals struct {
	requests, inputReports, inputTokens, estimatedInputTokens           uint64
	readReports, readTokens, readInputTokens, writeReports, writeTokens uint64
	costReports, costMicros, outputReports, outputTokens                uint64
	unpairedReadReports, unpairedReadTokens                             uint64
	estimatedOutputReports, estimatedOutputTokens                       uint64
	predictionSamples, predictionError                                  uint64
}

const maxSafeCounter = 1<<53 - 1

func validCounter(v *uint64) bool { return v != nil && *v <= maxSafeCounter }

// Keep older op readers working without manufacturing a zero when a provider
// omitted a field. The event contains a fixed numeric projection only.
func traceUsage(fields map[string]any, run *v1.RunRecord) {
	events := []any{map[string]any{"type": "stream_end", "finishReason": run.FinishReason}}
	if u := run.Usage; loop.ProviderUsage(u) {
		usage := make(map[string]any)
		project := func(event, legacy string, value *uint64) {
			if !validCounter(value) {
				return
			}
			usage[event] = *value
			if legacy != "" {
				fields[legacy] = *value
			}
		}
		project("totalInputTokens", "inputTokens", u.InputTokens)
		project("totalOutputTokens", "outputTokens", u.OutputTokens)
		project("totalTokens", "totalTokens", u.TotalTokens)
		project("inputCachedTokens", "", u.CacheRead)
		project("inputWriteCacheTokens", "", u.CacheWrite)
		project("outputReasoningTokens", "", u.ReasoningTokens)
		if validCounter(u.CostMicros) {
			cost := float64(u.GetCostMicros()) / 1e6
			fields["totalCost"], usage["cost"] = cost, cost
		}
		if len(usage) > 0 {
			events = append(events, map[string]any{"type": "llm_result", "result": map[string]any{"usage": usage}})
		}
	}
	fields["events"] = events
}

func (s *usageTotals) add(actual *v1.TokenUsage, prediction, observedOutput uint64, comparable bool) {
	s.requests++
	if validCounter(actual.InputTokens) {
		s.inputReports++
		n := actual.GetInputTokens()
		s.inputTokens = loop.Add(s.inputTokens, n)
		if validCounter(actual.CacheRead) && actual.GetCacheRead() <= n {
			s.readReports++
			s.readTokens = loop.Add(s.readTokens, actual.GetCacheRead())
			s.readInputTokens = loop.Add(s.readInputTokens, n)
		}
		if comparable {
			s.predictionSamples++
			s.predictionError = loop.Add(s.predictionError, max(prediction, n)-min(prediction, n))
		}
	} else {
		s.estimatedInputTokens = loop.Add(s.estimatedInputTokens, prediction)
		// Keep reads without a denominator out of both sides of the
		// weighted hit rate, while preserving their independent totals.
		if actual.InputTokens == nil && validCounter(actual.CacheRead) {
			s.unpairedReadReports++
			s.unpairedReadTokens = loop.Add(s.unpairedReadTokens, actual.GetCacheRead())
		}
	}
	if validCounter(actual.CacheWrite) && (!validCounter(actual.InputTokens) || actual.GetCacheWrite() <= actual.GetInputTokens()) {
		s.writeReports++
		s.writeTokens = loop.Add(s.writeTokens, actual.GetCacheWrite())
	}
	if validCounter(actual.OutputTokens) {
		s.outputReports++
		s.outputTokens = loop.Add(s.outputTokens, actual.GetOutputTokens())
	} else if actual.OutputTokens == nil && observedOutput > 0 {
		s.estimatedOutputReports++
		s.estimatedOutputTokens = loop.Add(s.estimatedOutputTokens, observedOutput)
	}
	if validCounter(actual.CostMicros) {
		s.costReports++
		s.costMicros = loop.Add(s.costMicros, actual.GetCostMicros())
	}
}

func (s usageTotals) panel() map[string]any {
	data := map[string]any{"requests": s.requests, "inputReports": s.inputReports, "readReports": s.readReports, "writeReports": s.writeReports, "costReports": s.costReports}
	optional := func(name string, reports, value uint64) {
		if reports > 0 && value <= maxSafeCounter {
			data[name] = value
		}
	}
	optional("inputTokens", s.inputReports, s.inputTokens)
	optional("estimatedInputTokens", s.requests-s.inputReports, s.estimatedInputTokens)
	optional("readTokens", s.readReports, s.readTokens)
	optional("readInputTokens", s.readReports, s.readInputTokens)
	optional("unpairedReadReports", s.unpairedReadReports, s.unpairedReadReports)
	optional("unpairedReadTokens", s.unpairedReadReports, s.unpairedReadTokens)
	optional("outputReports", s.outputReports, s.outputReports)
	optional("outputTokens", s.outputReports, s.outputTokens)
	optional("estimatedOutputReports", s.estimatedOutputReports, s.estimatedOutputReports)
	optional("estimatedOutputTokens", s.estimatedOutputReports, s.estimatedOutputTokens)
	optional("writeTokens", s.writeReports, s.writeTokens)
	optional("costMicros", s.costReports, s.costMicros)
	if s.readInputTokens > 0 && s.readInputTokens <= maxSafeCounter {
		data["hitRate"] = float64(s.readTokens) / float64(s.readInputTokens)
	}
	return data
}

// Calibration is a diagnostic, never a way to raise a token limit or
// substitute estimates into the provider ledger. Its entire lifetime is a
// continuous execution of the same authorized route on one worker.
type usageScope struct {
	provider, model, route, authorization, protocol, estimator string
	generation, policy, tools, instructions, capabilities      uint64
}
type turnUsage struct {
	scope       usageScope
	totals      usageTotals
	calibration calibrationWindow
	prediction  map[string]any
}

func (u *turnUsage) record(req *v1.StreamModelRequest, run *v1.RunRecord, evidence *v1.RequestEvidence, e *v1.ContextEstimate, observedOutput uint64, metrics *usageMetrics) {
	p := req.GetPlan()
	r, v := p.GetRoute(), p.GetVersions()
	protocol := evidence.GetProtocol()
	if protocol == "" {
		protocol = r.GetProtocol()
	}
	scope := usageScope{
		provider: req.Provider, model: req.Model, route: r.GetRouteRef(), authorization: r.GetAuthorizationRef(), protocol: protocol, estimator: e.GetEstimator(),
		generation: p.GetGeneration(), policy: v.GetPolicy(), tools: v.GetTools(), instructions: v.GetInstructions(), capabilities: v.GetCapabilities(),
	}
	if scope != u.scope {
		*u = turnUsage{scope: scope}
	}
	actual := run.Usage
	if !loop.ProviderUsage(actual) {
		actual = &v1.TokenUsage{}
	}
	comparable := run.ErrorClass == "" && plainText(e) && scope.route != "" && scope.authorization != ""
	prediction := e.GetInput()
	u.prediction = nil
	if comparable {
		prediction, u.prediction = u.calibration.predict(e)
		if validCounter(actual.InputTokens) {
			u.calibration.observe(prediction, e.Input, actual.GetInputTokens())
		}
	} else {
		u.calibration = calibrationWindow{}
	}
	metrics.observe(scope, u.totals.requests == 0, actual, prediction, observedOutput, comparable)
	u.totals.add(actual, prediction, observedOutput, comparable)
}

func plainText(e *v1.ContextEstimate) bool {
	if e == nil || e.Input == 0 || e.Input > maxSafeCounter || e.Media != 0 || e.Estimator == "" || e.Compression != "none" {
		return false
	}
	for _, section := range e.Sections {
		if section.Tokens > 0 && section.Id != "system" && section.Id != "history" {
			return false
		}
	}
	return true
}

// Evaluate each prediction before inserting its truth. Store only ratios and
// errors, with no prompt, message IDs, or customer data.
const calibrationSize = 32

type calibrationWindow struct {
	ratios, errors [calibrationSize]float64
	count, zeros   uint64
	zeroError      float64
}

func median(sorted []float64) float64 {
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}

func (c *calibrationWindow) predict(e *v1.ContextEstimate) (uint64, map[string]any) {
	n := int(min(c.count, calibrationSize))
	pred := e.Input
	panel := map[string]any{"source": "estimated", "estimator": e.Estimator, "rawInput": e.Input, "samples": n, "confidence": "low"}
	if n > 0 {
		ratios, errors := c.ratios, c.errors
		slices.Sort(ratios[:n])
		slices.Sort(errors[:n])
		panel["signedMedian"] = median(errors[:n])
		for i := range n {
			errors[i] = math.Abs(errors[i])
		}
		slices.Sort(errors[:n])
		panel["p95RelativeError"] = errors[(95*n+99)/100-1]
		if factor := median(ratios[:n]); n >= 4 && factor >= 0.25 && factor <= 4 && float64(pred)*factor <= maxSafeCounter {
			pred = uint64(math.Round(float64(pred) * factor))
			panel["factor"], panel["confidence"] = factor, "calibrated"
		}
	}
	if c.zeros > 0 {
		panel["zeroSamples"], panel["absoluteErrorAtZero"] = c.zeros, c.zeroError/float64(c.zeros)
	}
	panel["prediction"] = pred
	return pred, panel
}

func (c *calibrationWindow) observe(pred, raw, truth uint64) {
	if truth == 0 {
		c.zeros++
		c.zeroError += float64(pred)
		return
	}
	i := c.count % calibrationSize
	c.ratios[i] = float64(truth) / float64(raw)
	c.errors[i] = (float64(pred) - float64(truth)) / float64(truth)
	c.count++
}
