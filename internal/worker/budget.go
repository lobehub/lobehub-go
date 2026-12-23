package worker

import (
	"encoding/json"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// reportedLimit is an explicit prompt count paired with the matching limit.
// The endpoint may report a shared context window or a separate input cap.
type reportedLimit struct {
	Input uint64 `json:"input"`
	Limit uint64 `json:"limit"`
	Scope string `json:"scope"`
}

func (l *reportedLimit) inputBound(r *v1.Route) (uint64, bool) {
	if l == nil || r == nil || l.Input == 0 || l.Limit == 0 || max(l.Input, l.Limit) > maxSafeCounter {
		return 0, false
	}
	bound := l.Limit
	switch l.Scope {
	case "context":
		if !r.IndependentWindows {
			bound -= min(bound, r.ReservedOutput)
		}
	case "input":
	default:
		return 0, false
	}
	return bound, bound < l.Input
}

// overflowPanel explains a request the provider refused as too long. The turn
// ends there: the user decides whether to compact and try again. The mapping
// contains bounded, whitelisted numbers even with full tracing disabled.
func overflowPanel(e *v1.RequestEvidence, route *v1.Route) map[string]any {
	panel := map[string]any{"source": "provider", "repairs": 0}
	var metadata struct {
		Overflow *reportedLimit `json:"overflow"`
	}
	if len(e.GetMappingJson()) > 1<<20 || json.Unmarshal([]byte(e.GetMappingJson()), &metadata) != nil {
		return panel
	}
	if bound, ok := metadata.Overflow.inputBound(route); ok {
		panel["input"], panel["limit"] = metadata.Overflow.Input, bound
	}
	return panel
}
