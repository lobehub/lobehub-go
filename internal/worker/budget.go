package worker

import (
	"encoding/json"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// Only explicit pre-acceptance overflows may influence repair. The mapping
// contains bounded, whitelisted numbers even with full tracing disabled.
func reportedLimit(e *v1.RequestEvidence, route *v1.Route) *compiler.ReportedLimit {
	if e.GetDisposition() != "rejected" || e.GetErrorClass() != "context_length_exceeded" || len(e.MappingJson) == 0 || len(e.MappingJson) > 1<<20 {
		return nil
	}
	var metadata struct {
		Overflow *compiler.ReportedLimit `json:"overflow"`
	}
	if json.Unmarshal([]byte(e.MappingJson), &metadata) != nil {
		return nil
	}
	if _, ok := metadata.Overflow.InputBound(route); !ok {
		return nil
	}
	return metadata.Overflow
}

// Keep the last confirmed request intact. A blocked local projection is not
// a model attempt, usage frame or dispatch. Include only finite counters and
// fixed section names. The normal checkpoint and commit carry this reason.
func (t *turn) blockContext(out *compiler.Compiled, local *compiler.BudgetError, repairs int) {
	if out == nil || out.Estimate == nil {
		return
	}
	panel := map[string]any{}
	if t.contextJSON == "" || json.Unmarshal([]byte(t.contextJSON), &panel) != nil || panel == nil {
		panel = compiler.Panel(out.Estimate, "", time.Now().UnixMilli(), nil, "not_sent")
		delete(panel, "attemptId")
	}
	panel["blocked"] = map[string]any{
		"source": "estimated", "repairs": repairs, "input": local.Required, "limit": local.Limit,
		"largest": local.Largest, "largestKind": local.LargestKind,
	}
	if raw, err := json.Marshal(panel); err == nil && len(raw) <= 64<<10 {
		t.contextJSON = string(raw)
	}
}
