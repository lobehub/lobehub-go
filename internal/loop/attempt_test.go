package loop

import (
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
	"slices"
	"testing"
	"time"
)

func TestRetryRequiresPositiveRejection(t *testing.T) {
	for _, reason := range []string{"context_length_exceeded", "unsupported_feature", "plan_changed"} {
		for _, test := range []struct {
			state string
			run   *v1.RunRecord
		}{
			{"unknown", &v1.RunRecord{ErrorClass: "provider_error"}},
			{"sent", &v1.RunRecord{ErrorClass: "provider_error"}},
			{"not_sent", &v1.RunRecord{ErrorClass: "sequence"}},
			{"rejected", &v1.RunRecord{ErrorClass: "provider_error", Response: &v1.ModelMessage{Content: "x"}}},
			{"not_sent", &v1.RunRecord{ErrorClass: "provider_error", Response: &v1.ModelMessage{Reasoning: "x"}}},
			{"rejected", &v1.RunRecord{ErrorClass: "provider_error", Response: &v1.ModelMessage{ToolCalls: []*v1.ToolCall{{}}}}},
			{"rejected", &v1.RunRecord{ErrorClass: "provider_error", Usage: &v1.TokenUsage{InputTokens: proto.Uint64(0)}}},
		} {
			var p Policy
			if p.After(test.run, &v1.RequestEvidence{Disposition: test.state, ErrorClass: reason}).Retry || p != (Policy{}) {
				t.Errorf("unsafe retry %s %+v", reason, test)
			}
		}
	}
	var p Policy
	var delays []time.Duration
	for _, reason := range []string{"unsupported_feature", "unsupported_feature", "plan_changed", "plan_changed", "context_length_exceeded", "context_length_exceeded", "context_length_exceeded", "wrong"} {
		d := p.After(&v1.RunRecord{ErrorClass: "provider_error"}, &v1.RequestEvidence{Disposition: "not_sent", ErrorClass: reason})
		if d.Retry {
			delays = append(delays, d.Delay)
		}
	}
	if !slices.Equal(delays, []time.Duration{0, 0}) || p != (Policy{Portable: true, Refreshed: true}) {
		t.Fatal("no retry ceiling", delays, p)
	}
}
func TestTransientFailuresBackOffLikeLegacy(t *testing.T) {
	seconds := func(n ...int) (out []time.Duration) {
		for _, v := range n {
			out = append(out, time.Duration(v)*time.Second)
		}
		return out
	}
	five := seconds(1, 2, 4, 8, 16)
	partial := &v1.ModelMessage{Content: "partial", ToolCalls: []*v1.ToolCall{{}}}
	for _, test := range []struct {
		name, provider, class, state, evidence, mapping string
		response                                        *v1.ModelMessage
		usage                                           *v1.TokenUsage
		want                                            []time.Duration
	}{
		{name: "host verdict", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"retry":true,"status":200}`, want: five},
		{name: "host refusal", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"retry":false,"status":503}`},
		{name: "retryable rejection", class: "provider_error", state: "rejected", evidence: "provider_error", mapping: `{"retry":true,"status":404}`, want: five},
		{name: "retryable after dispatch", class: "provider_error", state: "sent", evidence: "provider_error", mapping: `{"retry":true,"status":403}`, want: five},
		{name: "exhausted quota", class: "provider_error", state: "rejected", evidence: "provider_error", mapping: `{"retry":false,"status":429}`},
		{name: "rejection without verdict", class: "provider_error", state: "rejected", evidence: "provider_error", mapping: `{"status":503}`},
		{name: "official rejection", provider: "lobehub", class: "provider_error", state: "rejected", evidence: "provider_error", mapping: `{"retry":true,"status":403}`},
		{name: "5xx", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"status":503}`, want: five},
		{name: "request timeout", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"status":408}`, want: five},
		{name: "connection", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{}`, want: five},
		{name: "after output", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"status":502}`, response: partial, usage: &v1.TokenUsage{InputTokens: proto.Uint64(9)}, want: five},
		{name: "unexplained stream error", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"status":200}`},
		{name: "invalid", class: "provider_error", state: "rejected", evidence: "provider_error", mapping: `{"status":401}`},
		{name: "rate limit", class: "provider_error", state: "rejected", evidence: "rate_limited", mapping: `{"status":429}`, want: five},
		{name: "adapter lost", class: "transport", want: five},
		// The relay retries its providers. It never sees a host that went away.
		{name: "adapter lost on the official route", provider: "lobehub", class: "transport", want: five},
		{name: "adapter refused", class: "adapter_refused"},
		{name: "official", provider: "lobehub", class: "provider_error", state: "unknown", evidence: "provider_error", mapping: `{"status":503}`},
		{name: "official limit", provider: "lobehub", class: "provider_error", state: "rejected", evidence: "rate_limited", mapping: `{"status":429}`},
		{name: "network empty", provider: "lobehub", class: "provider_error", state: "unknown", evidence: "network_empty", want: seconds(1, 2, 4)},
		{name: "empty", class: "provider_error", state: "unknown", evidence: "empty", mapping: `{"status":200}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var p Policy
			var delays []time.Duration
			for range 8 {
				var e *v1.RequestEvidence
				if test.evidence != "" {
					e = &v1.RequestEvidence{Disposition: test.state, ErrorClass: test.evidence, MappingJson: test.mapping}
				}
				if d := p.After(&v1.RunRecord{Provider: test.provider, ErrorClass: test.class, Response: test.response, Usage: test.usage}, e); d.Retry {
					delays = append(delays, d.Delay)
				}
			}
			if !slices.Equal(delays, test.want) {
				t.Fatal("wrong schedule", delays)
			}
		})
	}
	if (&Policy{Backoffs: 20}).delay() != 30*time.Second {
		t.Fatal("backoff has no ceiling")
	}
}
func TestUsageAuthorityAndPartialCounters(t *testing.T) {
	old := &v1.TokenUsage{Source: "provider", EvidenceVersion: 3, InputTokens: proto.Uint64(5), CacheRead: proto.Uint64(0)}
	latest := MergeUsage(old, &v1.TokenUsage{Source: "provider", EvidenceVersion: 4, OutputTokens: proto.Uint64(2)})
	for _, stale := range []*v1.TokenUsage{nil, {Source: "estimated", EvidenceVersion: 5, InputTokens: proto.Uint64(10)}, {Source: "provider", EvidenceVersion: 1, InputTokens: proto.Uint64(30)}} {
		latest = MergeUsage(latest, stale)
	}
	if Counted(latest) != 7 || latest.CacheRead == nil || old.OutputTokens != nil || latest.ReasoningTokens != nil {
		t.Fatal(latest)
	}
	latest = MergeUsage(latest, &v1.TokenUsage{EvidenceVersion: 4, Source: "provider", TotalTokens: proto.Uint64(0)})
	if Counted(latest) != 0 || latest.GetInputTokens() != 5 || Add(^uint64(0), 3) != ^uint64(0) {
		t.Fatal(latest)
	}
}
func TestSpeedExcludesHeartbeatsAndUsageTail(t *testing.T) {
	start := time.Now()
	s := Speed{Start: start}
	s.Observe(start.Add(100*time.Millisecond), "", 0)
	if s.Panel(false) != nil {
		t.Fatal("received no output")
	}
	s.Observe(start.Add(400*time.Millisecond), "reasoning", 4)
	if panel := s.Panel(true); panel["tokensPerSecond"] != nil || panel["visibleMs"] != nil || panel["partial"] != true {
		t.Fatal(panel)
	}
	s.Observe(start.Add(650*time.Millisecond), "text", 5)
	s.Observe(start.Add(2400*time.Millisecond), "text", 104)
	s.Observe(start.Add(3200*time.Millisecond), "", 509)
	o := s.Panel(false)
	if o["source"] != "estimated" || o["firstKind"] != "reasoning" || o["firstTokenMs"] != int64(400) || o["tokensPerSecond"] != float64(50) || o["visibleMs"] != int64(650) || o["overallTokensPerSecond"] != float64(104)/float64(2.4) {
		t.Fatal(o)
	}
}
func TestOrderedControlsAndLimits(t *testing.T) {
	for _, row := range []struct {
		stop, changed bool
		failed        string
		pending       int
		want          string
	}{
		{true, true, "error", 1, "stopped"}, {false, false, "interrupted", 0, "error"}, {false, true, "", 1, "actions"}, {false, false, "", 1, "model"}, {false, false, "", 0, "finish"},
	} {
		if got := NextIntent(row.stop, row.changed, &v1.RunRecord{ErrorClass: row.failed}, row.pending); got != row.want {
			t.Fatal(row, got)
		}
	}
	b := &v1.Budget{MaxRuns: 2, MaxTokens: 20, DeadlineMs: 10, MaxDepth: 2, Depth: 2}
	d := &v1.RecoveryDelta{UsedTokens: 19, Runs: []*v1.RunRecord{{}}}
	if Limit(b, d, 9) != "" || Limit(b, d, 10) != "deadline" {
		t.Fatal("deadline")
	}
	b.Depth++
	if Limit(b, d, 1) != "budget" {
		t.Fatal("depth")
	}
	b.Depth--
	d.UsedTokens++
	if Limit(b, d, 1) != "budget" {
		t.Fatal("tokens")
	}
	d.UsedTokens--
	d.Runs = append(d.Runs, &v1.RunRecord{})
	if Limit(b, d, 1) != "max_steps" {
		t.Fatal("iteration limit")
	}
}
