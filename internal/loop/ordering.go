package loop

import (
	"encoding/json"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// An order constraint belongs to the original response, including after a
// pending action has moved to another owner turn. Recovery rows may arrive
// in database order, which need not match the provider's emission order.
type responseKey struct {
	turn, attempt string
	iterationNo   uint32
}

func response(a *v1.Action) responseKey {
	p := a.Proposal
	return responseKey{p.OriginTurn, p.AttemptId, p.IterationNo}
}

func resource(call *v1.ToolCall, key string) string {
	var args map[string]json.RawMessage
	var identifier string
	if json.Unmarshal([]byte(call.ArgumentsJson), &args) != nil || json.Unmarshal(args[key], &identifier) != nil {
		return ""
	}
	return strings.TrimSpace(identifier)
}

// A failed or declined write releases its place. Only an explicit depends_on
// needs a successful result. Unknown executions cannot be overtaken safely.
func inOrder(a *v1.Action, def *v1.ToolDefinition, earlier []*v1.Action, defs map[string]*v1.ToolDefinition) (bool, error) {
	if !def.Ordered && def.SerializeBy == "" {
		return true, nil
	}
	p := a.Proposal
	var key string
	if def.SerializeBy != "" {
		key = resource(p.Call, def.SerializeBy)
	}
	for _, prev := range earlier {
		other := prev.Proposal
		if prev == a || other.Call.Index > p.Call.Index {
			continue
		}
		if other.Call.Index == p.Call.Index {
			return false, ErrCalls
		}
		prior := defs[other.Call.Name]
		if !Current(prior, prev) {
			// A replaced tool cannot start any more. Only a call that was
			// already handed out can still take effect and keeps its place.
			switch prev.Status {
			case "unknown":
				return false, ErrDependency
			case "claimed":
				return false, nil
			}
			continue
		}
		blocked := def.Ordered && prior.Ordered
		if !blocked && def.SerializeBy != "" && prior.SerializeBy != "" && def.Namespace == prior.Namespace && p.Target == other.Target {
			before := resource(other.Call, prior.SerializeBy)
			blocked = before == "" || key == "" || key == before
		}
		if !blocked {
			continue
		}
		if prev.Status == "unknown" {
			return false, ErrDependency
		}
		return false, nil
	}
	return true, nil
}
