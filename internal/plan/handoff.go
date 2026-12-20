package plan

import (
	"encoding/json"
	"strconv"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The history may include a stale pending placeholder and a newer receipt.
// Only a host-bound action may supersede it. Never decode status from result
// bodies or use a tool name, text, or provider call ID alone as authority.
type actionFact struct {
	ID         string `json:"actionId"`
	Status     string `json:"status"`
	Version    uint64 `json:"version,string"`
	superseded bool
}

type actionFacts map[string]*actionFact

func currentFacts(in Input) actionFacts {
	if len(in.Actions) == 0 {
		return nil
	}
	current := make(map[string]*v1.Action, len(in.Actions))
	for _, a := range in.Actions {
		id := a.GetProposal().GetActionId()
		if id != "" && a.GetVersion() > current[id].GetVersion() {
			current[id] = a
		}
	}
	result := make(actionFacts)
	for _, m := range in.History {
		if m.GetRole() != "tool" && (m.GetRole() != "user" || m.Name == "") {
			continue
		}
		id, revision, found := strings.Cut(m.Id, "/")
		a := current[id]
		if !found || a == nil || m.ParentId == "" || m.ParentId != a.Proposal.AttemptId {
			continue
		}
		version, err := strconv.ParseUint(revision, 10, 64)
		if err != nil || version == 0 || version > a.Version {
			continue
		}
		call := a.Proposal.Call
		if call == nil || m.Role == "tool" && m.ToolCallId != call.Id || m.Role == "user" && m.Name != call.Name {
			continue
		}
		switch a.Status {
		case "pending", "claimed", "approved", "completed", "failed", "cancelled", "expired", "rejected", "unknown":
			result[m.Id] = &actionFact{ID: id, Status: a.Status, Version: a.Version, superseded: version < a.Version}
		}
	}
	return result
}

func (facts actionFacts) outstanding(e exchange) bool {
	for _, m := range e.source {
		if fact := facts[m.Id]; fact != nil {
			switch fact.Status {
			case "pending", "approved", "claimed":
				return true
			}
		} else if m.Role == "tool" && strings.Contains(m.Content, `"pending_approval"`) {
			// A legacy placeholder can outlive the original turn's action index.
			// Also protect it when the target converted tool rows to quoted text.
			return true
		}
	}
	return false
}

func (facts actionFacts) totals(groups []exchange) string {
	if len(facts) == 0 {
		return ""
	}
	counts := map[string]int{}
	seen := map[string]bool{}
	for _, group := range groups {
		for _, m := range group.source {
			if fact := facts[m.Id]; fact != nil && !seen[fact.ID] {
				seen[fact.ID] = true
				counts[fact.Status]++
			}
		}
	}
	if len(counts) == 0 {
		return ""
	}
	raw, _ := json.Marshal(counts)
	return " Current action states: " + string(raw) + "."
}
