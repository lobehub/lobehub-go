package plan

import (
	"slices"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

const ManualCompactionFeature = "manual_compaction.v1"

// Select only complete exchanges on this authorized spine. A deleted anchor,
// a duplicate ID or a cut inside a call/result pair no longer selects anything.
func manualEnd(groups []exchange, through string) int {
	end := 0
	for i, g := range groups {
		for j, m := range g.source {
			if m.GetId() == through {
				if end != 0 || j+1 != len(g.source) {
					return 0
				}
				end = i + 1
			}
		}
	}
	return end
}

// A manual selection is a boundary, never a saved summary. The worker
// projects from current sources on every preview, send, repair and takeover.
// Retain the raw exchange slices only for this compile: a subsequent budget
// repair must summarize originals, not another summary's framing.
func applyManual(all []exchange, historyStart int, out *Compiled, in Input) []exchange {
	receipt := &v1.ManualCompaction{}
	out.Estimate.ManualCompaction = receipt
	end := historyStart + manualEnd(all[historyStart:], out.Plan.ManualCompactThrough)
	if end == historyStart {
		return all
	}
	facts := currentFacts(in)
	eligible := func(g exchange) bool { return !g.pinned && !facts.outstanding(g) }
	result := slices.Clone(all[:historyStart])
	for i := historyStart; i < end; {
		if !eligible(all[i]) {
			result = append(result, all[i])
			i++
			continue
		}
		start := i
		var original uint64
		for i < end && eligible(all[i]) {
			original += all[i].units.Total()
			i++
		}
		batch := all[start:i]
		summary, hasExcerpts := summarize(batch, 1536, facts)
		if !hasExcerpts || summary.units.Total() >= original {
			result = append(result, batch...)
			continue
		}
		for _, g := range batch {
			for _, m := range g.source {
				if receipt.MessageCount == 0 {
					receipt.FirstMessageId = m.Id
				}
				receipt.LastMessageId = m.Id
				receipt.MessageCount++
			}
		}
		summary.originals = batch
		recordSummary(out, batch, &summary, "manual_compaction")
		result = append(result, summary)
	}
	if receipt.MessageCount == 0 {
		return all
	}
	result = append(result, all[end:]...)
	estimate := countGroups(result, out.Plan, out.System)
	receipt.BeforeTokens, receipt.AfterTokens = out.Raw, estimate.Input
	estimate.ManualCompaction, estimate.Compression = receipt, "extractive"
	out.Estimate = estimate
	return result
}

func originalExchanges(groups []exchange) []exchange {
	if !slices.ContainsFunc(groups, func(g exchange) bool { return g.originals != nil }) {
		return groups
	}
	var originals []exchange
	for _, g := range groups {
		if g.originals != nil {
			originals = append(originals, g.originals...)
		} else {
			originals = append(originals, g)
		}
	}
	return originals
}

func recordSummary(out *Compiled, groups []exchange, replacement *exchange, reason string) {
	msg := replacement.output[0]
	msg.Version = coverageVersion(originalExchanges(groups))
	for _, e := range groups {
		// A manual replacement already recorded its real source IDs.
		if e.originals != nil {
			continue
		}
		for _, m := range e.source {
			if m.GetId() != "" {
				out.Covered = append(out.Covered, m.Id)
			}
		}
		if len(e.source) == 0 {
			for _, m := range e.output {
				out.Covered = append(out.Covered, m.Id)
			}
		}
	}
	out.Changes = append(out.Changes, Change{Source: msg.Id, Kind: "summarized", Reason: reason, Version: msg.Version})
}
