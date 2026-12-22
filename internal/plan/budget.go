// Package plan compiles credential-free, authorized inputs without I/O.
// Execution and previews must use the same units and reservation rules.
package plan

import (
	"slices"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

const EstimatorVersion = "utf8-struct-v1"

func subtract(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}

// Budget accounts for shared vs independent input and output windows. A
// missing limit is distinct from an explicit zero.
func Budget(r *v1.Route) (uint64, bool) {
	if r == nil {
		return 0, false
	}
	var bound uint64
	if r.IndependentWindows {
		if r.InputLimit == nil {
			return 0, false
		}
		bound = r.GetInputLimit()
	} else {
		if r.ContextWindow == 0 && r.InputLimit == nil {
			return 0, false
		}
		bound = subtract(r.ContextWindow, r.ReservedOutput)
		if r.InputLimit != nil && (r.ContextWindow == 0 || r.GetInputLimit() < bound) {
			bound = r.GetInputLimit()
		}
	}
	return subtract(bound, r.SafetyMargin), true
}

// Text is a deterministic fallback, not a provider tokenizer. Count escaped
// structural bytes and non-ASCII characters separately and carry the source.
func Text(s string) uint64 {
	var counter TextCounter
	return counter.Write(s)
}

// TextCounter rounds only once at the end of a prefix. Splitting one
// provider event into many small text deltas does not inflate its speed.
type TextCounter struct{ quarters uint64 }

func (c *TextCounter) Write(s string) uint64 {
	quarters := c.quarters
	for _, r := range s {
		switch {
		case r > 127:
			quarters += 4
		case r == '"' || r == '\\' || r < ' ':
			quarters += 2
		default:
			quarters++
		}
	}
	c.quarters = quarters
	return (quarters + 3) / 4
}

func System(p *v1.Plan) string {
	var lines []string
	for _, item := range p.GetMaterials() {
		switch item.Kind {
		case "system", "instruction", "identity", "directory":
			if item.Text != "" {
				lines = append(lines, item.Text)
			}
		}
	}
	return strings.Join(lines, "\n\n")
}

func Supports(r *v1.Route, name string) bool { return slices.Contains(r.GetCapabilities(), name) }

type Units struct {
	Body, Results, Calls, Reasoning, Signatures, References, Media, MediaTokens uint64
	UnknownMedia                                                                bool
}

func Measure(m *v1.ModelMessage) Units {
	u := Units{}
	n := Text(m.Content) + Text(m.Role) + Text(m.Name) + 3
	if m.Role == "tool" {
		u.Results = n
	} else {
		u.Body = n
	}
	u.Reasoning = Text(m.Reasoning)
	u.Signatures = Text(m.Signature)
	u.References = Text(m.ToolCallId)
	for _, c := range m.ToolCalls {
		u.Calls += Text(c.Name) + Text(c.ArgumentsJson) + Text(c.Id) + 4
		u.Signatures += Text(c.Signature)
	}
	for _, p := range m.Parts {
		if p.AttachmentRef != "" || p.Kind == "tool-image" {
			u.Media++
			if p.Tokens == nil {
				u.UnknownMedia = true
			} else {
				u.MediaTokens += p.GetTokens()
			}
		} else {
			u.Body += Text(p.Text)
		}
	}
	return u
}

func (u *Units) Add(v Units) {
	u.Body += v.Body
	u.Results += v.Results
	u.Calls += v.Calls
	u.Reasoning += v.Reasoning
	u.Signatures += v.Signatures
	u.References += v.References
	u.Media += v.Media
	u.MediaTokens += v.MediaTokens
	u.UnknownMedia = u.UnknownMedia || v.UnknownMedia
}
func (u Units) Total() uint64 {
	return u.Body + u.Results + u.Calls + u.Reasoning + u.Signatures + u.References + u.MediaTokens
}

func Tools(p *v1.Plan) uint64 {
	if !Supports(p.Route, "tools") {
		return 0
	}
	var total uint64
	for _, tool := range p.Tools {
		total += Text(tool.Name) + Text(tool.Description) + Text(tool.SchemaJson) + 6
	}
	return total
}

func Estimate(p *v1.Plan, system string, messages []*v1.ModelMessage) *v1.ContextEstimate {
	var u Units
	for _, m := range messages {
		u.Add(Measure(m))
	}
	return FromUnits(p, Text(system), Tools(p), u)
}

func FromUnits(p *v1.Plan, system, tools uint64, u Units) *v1.ContextEstimate {
	r := p.Route
	budget, known := Budget(r)
	e := &v1.ContextEstimate{Generation: p.Generation, Model: r.Model, Provider: r.Provider, Window: r.ContextWindow, Reserved: r.ReservedOutput, Budget: budget, Estimator: EstimatorVersion, Media: u.Media, Compression: "none"}
	add := func(id, label string, n uint64) {
		e.Sections = append(e.Sections, &v1.ContextSection{Id: id, Label: label, Tokens: n, Estimated: true})
		e.Input += n
	}
	add("system", "Instructions", system)
	add("tools", "Tool definitions", tools)
	add("history", "Messages", u.Body)
	add("results", "Tool results", u.Results)
	add("calls", "Tool requests", u.Calls)
	add("references", "Tool call references", u.References)
	add("reasoning", "Reasoning", u.Reasoning)
	add("signatures", "Provider metadata", u.Signatures)
	add("media", "Media", u.MediaTokens)
	if u.UnknownMedia {
		e.Unknown = append(e.Unknown, "media_tokens")
	}
	if !known || r.WindowEstimated {
		e.Unknown = append(e.Unknown, "window")
	}
	threshold := budget
	if r.CompressionThreshold != nil {
		threshold = min(threshold, r.GetCompressionThreshold())
	}
	if known && e.Input > threshold {
		e.Compression = "may_compress"
	}
	return e
}

func Panel(e *v1.ContextEstimate, attempt string, at int64, usage *v1.TokenUsage, disposition string) map[string]any {
	total := e.Input
	measured := loop.ProviderUsage(usage) && usage.InputTokens != nil && usage.GetInputTokens() <= 1<<53-1
	if measured {
		total = usage.GetInputTokens()
	}
	sections := make([]map[string]any, 0, len(e.Sections))
	for _, s := range e.Sections {
		sections = append(sections, map[string]any{"id": s.Id, "label": s.Label, "estimated": s.Estimated, "tokens": s.Tokens})
	}
	p := map[string]any{"model": e.Model, "provider": e.Provider, "estimated": !measured, "estimator": e.Estimator, "window": e.Window, "reserved": e.Reserved, "input": total, "rawInput": e.Input, "budget": e.Budget, "media": e.Media, "overage": subtract(total, e.Budget), "remaining": int64(e.Budget) - int64(total), "compression": e.Compression, "sections": sections, "attemptId": attempt, "sampledAt": at, "disposition": disposition, "pendingActions": e.PendingActions}
	if len(e.Unknown) > 0 {
		p["unknown"] = e.Unknown
	}
	if measured {
		p["adjustment"] = int64(total) - int64(e.Input)
	}
	if loop.ProviderUsage(usage) || usage.GetSource() == "estimated" {
		source := usage.Source
		if source == "" {
			source = "provider"
		}
		values := map[string]any{"source": source}
		for key, v := range map[string]*uint64{"inputTokens": usage.InputTokens, "outputTokens": usage.OutputTokens, "totalTokens": usage.TotalTokens, "reasoningTokens": usage.ReasoningTokens, "cacheRead": usage.CacheRead, "cacheWrite": usage.CacheWrite, "costMicros": usage.CostMicros} {
			if v != nil && *v <= 1<<53-1 {
				values[key] = *v
			}
		}
		p["usage"] = values
		if usage.EvidenceVersion <= 1<<53-1 {
			p["evidenceVersion"] = usage.EvidenceVersion
		}
	}
	return p
}
