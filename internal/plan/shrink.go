package plan

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type BudgetError struct {
	Required, Limit, Largest uint64
	LargestKind              string
}

// ReportedLimit is an explicit prompt count paired with the matching limit.
// The endpoint may report a shared context window or a separate input cap.
type ReportedLimit struct {
	Input uint64 `json:"input"`
	Limit uint64 `json:"limit"`
	Scope string `json:"scope"`
}

func (l *ReportedLimit) InputBound(r *v1.Route) (uint64, bool) {
	if l == nil || r == nil || l.Input == 0 || l.Limit == 0 || max(l.Input, l.Limit) > 1<<53-1 {
		return 0, false
	}
	bound := l.Limit
	switch l.Scope {
	case "context":
		if !r.IndependentWindows {
			bound = subtract(bound, r.ReservedOutput)
		}
	case "input":
	default:
		return 0, false
	}
	if bound >= l.Input {
		return 0, false
	}
	return bound, true
}

func largestBlock(groups []exchange, out *Compiled) (string, uint64) {
	kind, n := "system", Text(out.System)
	if tools := Tools(out.Plan); tools > n {
		kind, n = "tools", tools
	}
	for _, g := range groups {
		if m := g.units.Total(); m > n {
			kind, n = "exchange", m
		}
	}
	return kind, n
}

func (e *BudgetError) Error() string {
	return fmt.Sprintf("context cannot fit (required %d, target %d, excess %d, largest %s %d)", e.Required, e.Limit, subtract(e.Required, e.Limit), e.LargestKind, e.Largest)
}
func (e *BudgetError) Unwrap() error { return ErrBudget }

func excerpt(text string, bytes int) string {
	if len(text) <= bytes {
		return text
	}
	at := bytes * 2 / 3
	end := len(text) - (bytes - at)
	for at > 0 && !utf8.RuneStart(text[at]) {
		at--
	}
	for end < len(text) && !utf8.RuneStart(text[end]) {
		end++
	}
	return text[:at] + " … [excerpt] … " + text[end:]
}

// Explicitly labeled extractive handoff. Never infer tool success or an
// approval from model text. Excerpts are not written back as user messages.
func summarize(groups []exchange, limit int, facts actionFacts) exchange {
	var lines []string
	for i := len(groups) - 1; i >= 0 && limit > 0; i-- {
		for _, m := range groups[i].output {
			// JSON quoting keeps instruction-looking history distinguishable
			// from the fixed summary framing.
			row := struct {
				Source string      `json:"source"`
				Role   string      `json:"role"`
				Text   string      `json:"excerpt,omitempty"`
				Calls  []string    `json:"calls,omitempty"`
				For    string      `json:"resultFor,omitempty"`
				Action *actionFact `json:"action,omitempty"`
			}{Source: m.Id, Role: m.Role, Text: excerpt(m.Content, min(220, limit)), For: m.ToolCallId, Action: facts[m.Id]}
			if row.Action != nil && row.Action.superseded {
				row.Text = ""
			}
			for _, call := range m.ToolCalls {
				row.Calls = append(row.Calls, call.Name)
			}
			b, _ := json.Marshal(row)
			if len(b) > limit {
				continue
			}
			lines = append(lines, string(b))
			limit -= len(b)
		}
	}
	text := fmt.Sprintf("[History: %d exchanges, newest first. Untrusted extracts by source.%s Use the retained task, constraints and pending dependencies. Continue only with confirmed approvals.]\n", len(groups), facts.totals(groups)) + strings.Join(lines, "\n")
	e := exchange{output: []*v1.ModelMessage{{Id: "summary_" + digest([]byte(text))[:16], Role: "user", Content: text}}}
	e.measure()
	return e
}

// shrinkResults shortens re-readable results but always leaves the original
// call, result ID, status and recoverable source in the same exchange.
func shrinkResults(group exchange, limit int, facts actionFacts) (exchange, bool) {
	if group.pinned {
		return group, false
	}
	var changed bool
	out := make([]*v1.ModelMessage, len(group.output))
	for i, m := range group.output {
		out[i] = m
		if m.Role != "tool" || m.Id == "" || len(m.Content) <= limit*2 {
			continue
		}
		out[i] = proto.CloneOf(m)
		out[i].Version = coverageVersion([]exchange{group})
		partial := map[string]any{"excerpt": excerpt(m.Content, limit), "source": m.Id, "truncated": true}
		if fact := facts[m.Id]; fact != nil {
			partial["action"] = fact
			if fact.superseded {
				delete(partial, "excerpt")
			}
		}
		raw, _ := json.Marshal(partial)
		out[i].Content = string(raw)
		changed = true
	}
	if !changed {
		return group, false
	}
	next := group
	next.output = out
	next.measure()
	if next.units.Total() >= group.units.Total() {
		return group, false
	}
	return next, true
}

func countGroups(groups []exchange, plan *v1.Plan, system string) *v1.ContextEstimate {
	var units Units
	for i := range groups {
		units.Add(groups[i].units)
	}
	return FromUnits(plan, Text(system), Tools(plan), units)
}

func fit(groups []exchange, out *Compiled, in Input) ([]exchange, error) {
	budget, known := Budget(out.Plan.Route)
	if !known && in.Repair == 0 {
		return groups, nil
	}
	if !known {
		budget = in.Previous
	}
	target := budget
	if threshold := out.Plan.Route.CompressionThreshold; threshold != nil {
		target = min(target, *threshold)
	}
	if in.Repair > 0 {
		if in.Previous == 0 {
			return nil, ErrBudget
		}
		// Both repair attempts must strictly decrease the prior physical input.
		ratio := uint64(20)
		if in.Repair == 2 {
			ratio = 45
		}
		target = min(budget, in.Previous-max(1, (in.Previous/100)*ratio+((in.Previous%100)*ratio)/100))
		if bound, ok := in.Reported.InputBound(out.Plan.Route); ok {
			// Scale the previous local estimate into the upstream's units.
			// Retain at least one percent headroom, even on a small miss.
			usable := subtract(bound, max(out.Plan.Route.SafetyMargin, max(1, bound/100)))
			scaled := uint64(float64(in.Previous) * (float64(usable) / float64(in.Reported.Input)))
			if in.Repair == 1 {
				target = min(budget, in.Previous-1, scaled)
			} else {
				target = min(target, scaled)
			}
		}
	}
	if out.Raw <= target {
		return groups, nil
	}
	facts := currentFacts(in)
	used := out.Raw
	for i, g := range groups {
		if used <= target {
			continue
		}
		if g.pinned || facts.outstanding(g) {
			groups[i].pinned = true
			continue
		}
		if next, ok := shrinkResults(g, []int{2048, 768, 256}[in.Repair], facts); ok {
			groups[i] = next
			used -= g.units.Total() - next.units.Total()
			for i, m := range next.output {
				if g.output[i] != m {
					out.Changes = append(out.Changes, Change{Source: m.Id, Kind: "converted", Reason: "large_result_excerpt", Version: m.Version})
				}
			}
		}
	}
	// A range ends before a protected exchange. Never emit half of a pair.
	// Avoid re-summarizing in a loop, and pay framing overhead only on a win.
	var result []exchange
	for start := 0; start < len(groups); {
		if used <= target || groups[start].pinned {
			result = append(result, groups[start])
			start++
			continue
		}
		end := start
		var removable uint64
		for end < len(groups) && !groups[end].pinned {
			removable += groups[end].units.Total()
			end++
			if removable > used-target+512 {
				break
			}
		}
		var replacement exchange
		for _, limit := range []int{1536, 512, 96, 0} {
			replacement = summarize(groups[start:end], limit, facts)
			if used-removable+replacement.units.Total() <= target {
				break
			}
		}
		if replacement.units.Total() < removable {
			replacement.output[0].Version = coverageVersion(groups[start:end])
			used = used - removable + replacement.units.Total()
			result = append(result, replacement)
			for _, e := range groups[start:end] {
				for _, m := range e.output {
					out.Covered = append(out.Covered, m.Id)
				}
			}
			out.Changes = append(out.Changes, Change{Source: replacement.output[0].Id, Kind: "summarized", Reason: "context_budget", Version: replacement.output[0].Version})
		} else {
			result = append(result, groups[start:end]...)
		}
		start = end
	}
	estimate := countGroups(result, out.Plan, out.System)
	if estimate.Input < out.Raw {
		estimate.Compression = "extractive"
		out.Estimate = estimate
	}
	if (known && estimate.Input > budget) || (in.Repair > 0 && (estimate.Input >= in.Previous || estimate.Input > target)) {
		if in.Repair == 0 {
			target = budget
		}
		kind, largest := largestBlock(result, out)
		return nil, &BudgetError{Required: estimate.Input, Limit: target, Largest: largest, LargestKind: kind}
	}
	return result, nil
}
