// Package loop owns the pure state transitions. All clocks, receipts and
// messages enter as data. It makes no network or storage calls.
package loop

import (
	"encoding/json"
	"strings"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type Policy struct {
	Repairs             int
	Portable, Refreshed bool
	OmittedSampler      bool
	FullTools           bool
	Backoffs            uint32
}
type Decision struct {
	Retry, Refresh bool
	Delay          time.Duration
	OmitSampler    string
}

// The official route is retried by its own relay.
const officialProvider = "lobehub"

const (
	transientRetries    = 5
	networkEmptyRetries = 3
	transientDelayMax   = 30 * time.Second
)

func (p *Policy) delay() time.Duration {
	return min(time.Second<<min(p.Backoffs, 5), transientDelayMax)
}

// transient returns how often a failure may be repeated unchanged. Partial
// output does not matter: the next attempt replaces the draft, and the usage of
// the failed one stays recorded.
func transient(run *v1.RunRecord, evidence *v1.RequestEvidence) uint32 {
	limit := uint32(transientRetries)
	if run.Provider == officialProvider {
		limit = 0
	}
	if run.ErrorClass == "transport" {
		return limit
	}
	if run.ErrorClass != "provider_error" || evidence == nil {
		return 0
	}
	switch evidence.ErrorClass {
	case "network_empty":
		return networkEmptyRetries
	case "rate_limited":
		return limit
	case "provider_error":
		if unavailable(evidence) {
			return limit
		}
	}
	return 0
}

// unavailable follows the host's verdict when it gives one, including for a
// definite refusal such as 403 or 404. Without it, only a server status or the
// absence of any response identifies an outage.
func unavailable(evidence *v1.RequestEvidence) bool {
	var detail struct {
		Retry  *bool `json:"retry"`
		Status int   `json:"status"`
	}
	if evidence.MappingJson != "" && json.Unmarshal([]byte(evidence.MappingJson), &detail) != nil {
		return false
	}
	if detail.Retry != nil {
		return *detail.Retry
	}
	return evidence.Disposition == "unknown" && (detail.Status == 0 || detail.Status == 408 || detail.Status == 425 || detail.Status >= 500)
}

func (p *Policy) After(run *v1.RunRecord, evidence *v1.RequestEvidence) Decision {
	if run == nil || run.ErrorClass == "" {
		return Decision{}
	}
	if limit := transient(run, evidence); p.Backoffs < limit {
		delay := p.delay()
		p.Backoffs++
		return Decision{Retry: true, Delay: delay}
	}
	// The remaining repairs change the request. They need proof that the
	// provider refused the original one without producing anything.
	if evidence == nil || run.Response.GetContent() != "" || run.Response.GetReasoning() != "" || len(run.Response.GetToolCalls()) > 0 || run.Usage != nil || run.ErrorClass != "provider_error" {
		return Decision{}
	}
	if evidence.Disposition != "not_sent" && evidence.Disposition != "rejected" {
		return Decision{}
	}
	switch evidence.ErrorClass {
	case "unsupported_tool_delta":
		if evidence.Disposition == "rejected" && !p.FullTools && run.Digest != "" && evidence.Digest == run.Digest {
			p.FullTools = true
			return Decision{Retry: true}
		}
	case "unsupported_temperature", "unsupported_top_p", "unsupported_frequency_penalty", "unsupported_presence_penalty":
		if evidence.Disposition == "rejected" && !p.OmittedSampler {
			p.OmittedSampler = true
			return Decision{Retry: true, OmitSampler: strings.TrimPrefix(evidence.ErrorClass, "unsupported_")}
		}
	case "context_length_exceeded":
		if p.Repairs < 2 {
			p.Repairs++
			return Decision{Retry: true}
		}
	case "unsupported_feature":
		if !p.Portable {
			p.Portable = true
			return Decision{Retry: true}
		}
	case "plan_changed":
		if evidence.Disposition == "not_sent" && !p.Refreshed {
			p.Refreshed = true
			return Decision{Retry: true, Refresh: true}
		}
	}
	return Decision{}
}

func NextIntent(stopped, actionUpdate bool, run *v1.RunRecord, pending int) string {
	switch {
	case stopped:
		return "stopped"
	case run.ErrorClass != "":
		return "error"
	case len(run.Response.GetToolCalls()) > 0 || actionUpdate:
		return "actions"
	case pending > 0:
		return "model"
	default:
		return "finish"
	}
}

// ProviderUsage also recognizes the original adapter's unsourced observations.
func ProviderUsage(u *v1.TokenUsage) bool {
	return u != nil && (u.Source == "" || u.Source == "provider")
}

func evidenceRank(u *v1.TokenUsage) int {
	switch {
	case ProviderUsage(u):
		return 3
	case u.Source == "derived":
		return 2
	case u.Source == "estimated":
		return 1
	default:
		return 0
	}
}

// Usage frames are cumulative snapshots. Evidence versions are comparable
// within a source. A late measured subset supersedes even a newer estimate,
// without turning the rest of that estimate into reported counters.
func MergeUsage(prior, fresh *v1.TokenUsage) *v1.TokenUsage {
	if fresh == nil {
		return prior
	}
	if prior == nil {
		return fresh
	}
	before, after := evidenceRank(prior), evidenceRank(fresh)
	if after < before || after == before && fresh.EvidenceVersion < prior.EvidenceVersion {
		return prior
	}
	if after > before || after == 0 {
		return fresh
	}
	out := &v1.TokenUsage{
		Source: fresh.Source, EvidenceVersion: fresh.EvidenceVersion, InputTokens: prior.InputTokens,
		OutputTokens: prior.OutputTokens, TotalTokens: prior.TotalTokens, CacheRead: prior.CacheRead,
		CacheWrite: prior.CacheWrite, ReasoningTokens: prior.ReasoningTokens, CostMicros: prior.CostMicros, UsageJson: prior.UsageJson,
	}
	if out.Source == "" {
		out.Source = prior.Source
	}
	if fresh.InputTokens != nil {
		out.InputTokens = fresh.InputTokens
	}
	if fresh.OutputTokens != nil {
		out.OutputTokens = fresh.OutputTokens
	}
	if fresh.TotalTokens != nil {
		out.TotalTokens = fresh.TotalTokens
	}
	if fresh.CacheRead != nil {
		out.CacheRead = fresh.CacheRead
	}
	if fresh.CacheWrite != nil {
		out.CacheWrite = fresh.CacheWrite
	}
	if fresh.ReasoningTokens != nil {
		out.ReasoningTokens = fresh.ReasoningTokens
	}
	if fresh.CostMicros != nil {
		out.CostMicros = fresh.CostMicros
	}
	if fresh.UsageJson != nil {
		out.UsageJson = fresh.UsageJson
	}
	return out
}
func Counted(usage *v1.TokenUsage) uint64 {
	if usage == nil {
		return 0
	}
	if usage.TotalTokens != nil {
		return usage.GetTotalTokens()
	}
	return Add(usage.GetInputTokens(), usage.GetOutputTokens())
}

func Add(a, b uint64) uint64 {
	if a+b < a {
		return ^uint64(0)
	}
	return a + b
}

// Limit takes the caller's clock as input. A rejected retry does not
// consume another iteration. Tokens from all accepted attempts do count.
func Limit(b *v1.Budget, d *v1.RecoveryDelta, now int64) string {
	if b.DeadlineMs > 0 && now >= b.DeadlineMs {
		return "deadline"
	}
	if (b.MaxTokens > 0 && d.UsedTokens >= b.MaxTokens) || b.Depth > b.MaxDepth {
		return "budget"
	}
	if b.MaxRuns > 0 && uint32(len(d.Runs)) >= b.MaxRuns {
		return "max_steps"
	}
	return ""
}
