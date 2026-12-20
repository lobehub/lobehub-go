package loop

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestSparseCountersUseOnlyComparableSources(t *testing.T) {
	for _, src := range []string{"", "provider"} {
		measured := &v1.TokenUsage{Source: src, OutputTokens: proto.Uint64(0), CacheRead: proto.Uint64(3)}
		for _, other := range []string{"estimated", "derived", "unknown"} {
			provisional := &v1.TokenUsage{Source: other, EvidenceVersion: 2, InputTokens: proto.Uint64(10), OutputTokens: proto.Uint64(7), CostMicros: proto.Uint64(1)}
			for _, v := range []*v1.TokenUsage{MergeUsage(provisional, measured), MergeUsage(measured, provisional)} {
				if !proto.Equal(v, measured) {
					t.Errorf("cross-source counters mislabeled as %q: %v", src, v)
				}
			}
		}
		fresh := &v1.TokenUsage{Source: "provider", EvidenceVersion: 1, InputTokens: proto.Uint64(12)}
		value := MergeUsage(MergeUsage(measured, fresh), fresh)
		if Counted(value) != 12 || value.OutputTokens == nil || value.GetCacheRead() != 3 || value.CostMicros != nil {
			t.Fatalf("lost prior observations or summed a duplicate: %v", value)
		}
	}
}

func TestSpeedUsesWholeFirstBlock(t *testing.T) {
	start := time.Now()
	s := Speed{Start: start}
	first := start.Add(400 * time.Millisecond)
	s.Observe(first, "reasoning", 1)
	s.Observe(first, "text", 4)
	s.Observe(first.Add(2*time.Second), "text", 104)
	if p := s.Panel(false); p["tokensPerSecond"] != float64(50) || p["firstKind"] != "reasoning" || p["visibleMs"] != int64(400) {
		t.Fatal("counted part of the first block as a later delta", p)
	}
	tool := Speed{Start: start}
	tool.Observe(first, "tool", 4)
	tool.Observe(first, "tool", 6)
	if p := tool.Panel(true); p["tokensPerSecond"] != nil || p["visibleMs"] != nil || p["overallTokensPerSecond"] != float64(15) {
		t.Fatal("single tool block fabricated a second sample", p)
	}
}
