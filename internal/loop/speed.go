package loop

import (
	"time"
)

// Speed measures delivery of useful chunks using a single monotonic clock.
// Delayed usage, framing and heartbeats are not generation time.
type Speed struct {
	Start                 time.Time
	first, last, visible  time.Time
	kind                  string
	firstCount, lastCount uint64
}

func (s *Speed) Observe(now time.Time, kind string, cumulative uint64) {
	if kind == "" {
		return
	}
	if s.first.IsZero() {
		s.first = now
		s.kind = kind
	}
	// Reasoning, text and several calls can share a single provider block.
	// All of its tokens already existed at the start of the measured span.
	if s.first.Equal(now) {
		s.firstCount = cumulative
	}
	if kind == "text" && s.visible.IsZero() {
		s.visible = now
	}
	s.last = now
	s.lastCount = cumulative
}

// EstimatedOutput counts only observed content. Zero means no countable
// block arrived, never an assertion about the provider's billable output.
func (s Speed) EstimatedOutput() uint64 { return s.lastCount }

// Boundaries exposes only monotonic process-local times. Zero indicates an
// absent observation, never a zero-latency sample.
func (s Speed) Boundaries() (first, visible, last time.Time) {
	return s.first, s.visible, s.last
}

func (s Speed) Panel(partial bool) map[string]any {
	if s.first.IsZero() {
		return nil
	}
	panel := map[string]any{"source": "estimated", "firstKind": s.kind, "partial": partial, "firstTokenMs": max(0, s.first.Sub(s.Start).Milliseconds())}
	if !s.visible.IsZero() {
		panel["visibleMs"] = max(0, s.visible.Sub(s.Start).Milliseconds())
	}
	if span := s.last.Sub(s.first); span > 0 && s.lastCount > s.firstCount {
		panel["tokensPerSecond"] = float64(s.lastCount-s.firstCount) / span.Seconds()
	}
	if elapsed := s.last.Sub(s.Start); elapsed > 0 {
		panel["overallTokensPerSecond"] = float64(s.lastCount) / elapsed.Seconds()
	}
	return panel
}
