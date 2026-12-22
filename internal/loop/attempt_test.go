package loop

import (
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
	"slices"
	"testing"
	"time"
)

func TestRetryRequiresPositiveRejection(t *testing.T) {
	for _, reason := range []string{"context_length_exceeded", "unsupported_feature", "rate_limited", "plan_changed"} {
		for _, test := range []struct {
			state string
			run   *v1.RunRecord
		}{
			{"unknown", &v1.RunRecord{ErrorClass: "provider_error"}},
			{"sent", &v1.RunRecord{ErrorClass: "provider_error"}},
			{"not_sent", &v1.RunRecord{ErrorClass: "transport"}},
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
	for _, reason := range []string{"rate_limited", "rate_limited", "rate_limited", "unsupported_feature", "unsupported_feature", "plan_changed", "plan_changed", "context_length_exceeded", "context_length_exceeded", "context_length_exceeded", "wrong"} {
		d := p.After(&v1.RunRecord{ErrorClass: "provider_error"}, &v1.RequestEvidence{Disposition: "not_sent", ErrorClass: reason})
		if d.Retry {
			delays = append(delays, d.Delay)
		}
	}
	if !slices.Equal(delays, []time.Duration{time.Second, 2 * time.Second, 0, 0, 0, 0}) || p != (Policy{Repairs: 2, Portable: true, Refreshed: true, Backoffs: 2}) {
		t.Fatal("no retry ceiling", delays, p)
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
