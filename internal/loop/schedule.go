package loop

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Match the Host's TOOL_CALL_BURST_LIMIT before any approval or grant.
const ToolCallBurstLimit = 50

// The legacy runtime stops at the 20th identical round. A lower number would cut
// off a model that polls a job with fixed arguments.
const toolCallRepeatLimit = 20

// Rounds in which every call was refused get two corrections before the stop.
const toolCallFeedbackLimit = 2

var ErrCalls = errors.New("invalid tool group")
var ErrDependency = errors.New("dependency did not complete")

// Require one JSON object and reject duplicate keys before a grant can
// be requested. Different runtimes otherwise disagree on which argument wins.
func value(d *json.Decoder, depth int) (any, error) {
	if depth > 128 {
		return nil, ErrCalls
	}
	token, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			key, err := d.Token()
			k, ok := key.(string)
			if err != nil || !ok {
				return nil, ErrCalls
			}
			if _, ok = m[k]; ok {
				return nil, ErrCalls
			}
			m[k], err = value(d, depth+1)
			if err != nil {
				return nil, err
			}
		}
		if close, err := d.Token(); err != nil || close != json.Delim('}') {
			return nil, ErrCalls
		}
		return m, nil
	case json.Delim('['):
		list := []any{}
		for d.More() {
			child, err := value(d, depth+1)
			if err != nil {
				return nil, err
			}
			list = append(list, child)
		}
		if close, err := d.Token(); err != nil || close != json.Delim(']') {
			return nil, ErrCalls
		}
		return list, nil
	default:
		return token, nil
	}
}

// Arguments checks that a call carries one JSON object without duplicate keys.
// Different runtimes otherwise disagree on which value wins. Absent arguments
// mean an empty object.
func Arguments(call *v1.ToolCall) (map[string]any, error) {
	if strings.TrimSpace(call.GetArgumentsJson()) == "" {
		return map[string]any{}, nil
	}
	decoder := json.NewDecoder(strings.NewReader(call.ArgumentsJson))
	decoder.UseNumber()
	decoded, err := value(decoder, 0)
	if err != nil {
		return nil, ErrCalls
	}
	args, ok := decoded.(map[string]any)
	if !ok {
		return nil, ErrCalls
	}
	if _, err = decoder.Token(); err != io.EOF {
		return nil, ErrCalls
	}
	return args, nil
}

// ProgressKeys never authorize execution. A receipt may arrive after the
// host has removed or replaced the declaration. Compare the actual registered
// proposals and their frozen versions, independent of today's tool catalog.
// Unusable arguments are compared as written.
func ProgressKeys(actions []*v1.Action) ([]string, error) {
	keys := make([]string, len(actions))
	for i, action := range actions {
		p := action.GetProposal()
		if p.GetCall() == nil {
			return nil, ErrCalls
		}
		var args any = strings.TrimSpace(p.Call.ArgumentsJson)
		if parsed, err := Arguments(p.Call); err == nil {
			args = parsed
		}
		raw, err := json.Marshal([]any{p.Call.Name, p.Target, action.Executor, p.DefinitionVersion, p.DeviceOwnerId, args})
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(raw)
		keys[i] = hex.EncodeToString(sum[:])
	}
	return keys, nil
}

// Validate checks the structure the whole group shares. An unknown tool or
// unusable arguments concern one call only: the host answers it and the other
// calls proceed. Dependencies are provider call IDs in the same attempt. Only
// earlier calls are valid, giving a deterministic DAG and no ambiguous cycles.
func Validate(calls []*v1.ToolCall) error {
	if len(calls) == 0 || len(calls) > ToolCallBurstLimit {
		return ErrCalls
	}
	seen := map[string]bool{}
	for _, call := range calls {
		if call.GetId() == "" || len(call.Id) > 512 || seen[call.Id] {
			return ErrCalls
		}
		parents := map[string]bool{}
		for _, id := range call.DependsOn {
			if !seen[id] || parents[id] {
				return ErrCalls
			}
			parents[id] = true
		}
		seen[call.Id] = true
	}
	return nil
}

// Unresolved reports a call to a tool that did not exist when the model asked.
func Unresolved(a *v1.Action) bool {
	return a.Status == "rejected" && a.GetProposal().GetDefinitionVersion() == 0
}

// Current reports whether an action can still run under this definition. The
// tool can be replaced while a person decides.
func Current(def *v1.ToolDefinition, a *v1.Action) bool {
	p := a.GetProposal()
	return def != nil && def.Target == p.Target && def.Version == p.DefinitionVersion && def.Executor == a.Executor
}

func pair(a *v1.Action, id string) [2]string { return [2]string{a.Proposal.AttemptId, id} }

// Only a host-accepted background child may continue after the parent
// resumes. Its completion can still satisfy dependencies in this group.
func BackgroundChild(a *v1.Action) bool {
	return a.Executor == "child" && a.Status == "claimed" && !a.WaitInTurn
}

// Batch selects safe reads together in declaration order. A write is
// exclusive unless a future manifest can prove resources are disjoint.
// A device may have only one active RPC in this turn at a time.
func Batch(actions []*v1.Action, defs map[string]*v1.ToolDefinition, now int64, parallel uint32) ([]*v1.Action, error) {
	bound := min(max(parallel, 1), 32)
	active := uint32(0)
	devices := map[string]bool{}
	byCall := map[[2]string]*v1.Action{}
	unresolved := map[responseKey][]*v1.Action{}
	exclusive := false
	for _, a := range actions {
		p := a.GetProposal()
		if p.GetCall() == nil || p.ActionId == "" {
			return nil, ErrCalls
		}
		key := pair(a, p.Call.Id)
		if byCall[key] != nil {
			return nil, ErrCalls
		}
		byCall[key] = a
		switch a.Status {
		case "pending", "approved", "claimed", "unknown":
			k := response(a)
			unresolved[k] = append(unresolved[k], a)
		}
		if a.Status != "claimed" || BackgroundChild(a) {
			continue
		}
		active++
		def := defs[p.Call.Name]
		if def == nil || !def.ReadOnly {
			exclusive = true
		}
		if a.Executor == "device" {
			devices[p.Target] = true
		}
	}
	if exclusive || active >= bound {
		return nil, nil
	}
	var batch []*v1.Action
	for _, a := range actions {
		p := a.Proposal
		if a.Status != "approved" || p.DeadlineMs <= now || a.Executor == "browser" {
			continue
		}
		def := defs[p.Call.Name]
		if !Current(def, a) {
			// Nothing can run, so there is no order or slot to respect. The
			// caller closes this one and tells the model.
			batch = append(batch, a)
			continue
		}
		ready, err := inOrder(a, def, unresolved[response(a)], defs)
		if err != nil {
			return nil, err
		}
		for _, id := range p.Call.DependsOn {
			parent := byCall[pair(a, id)]
			if parent == nil || parent == a {
				return nil, ErrCalls
			}
			switch parent.Status {
			case "claimed", "pending", "approved":
				ready = false
			case "completed":
				if parent.Receipt == nil || parent.Receipt.Status != "completed" {
					return nil, ErrDependency
				}
			default:
				return nil, ErrDependency
			}
		}
		if !ready || a.Executor == "device" && devices[p.Target] {
			continue
		}
		if !def.ReadOnly {
			if active == 0 {
				return []*v1.Action{a}, nil
			}
			break
		}
		if a.Executor == "device" {
			devices[p.Target] = true
		}
		batch = append(batch, a)
		active++
		if active == bound {
			break
		}
	}
	return batch, nil
}

// RecordProgress ignores provider-generated call IDs and timestamps. A new
// user instruction or an action receipt breaks an otherwise repeating cycle.
func RecordProgress(state *v1.RecoveryDelta, keys []string, calls []*v1.Action, inputs []*v1.ModelMessage) bool {
	h := sha256.New()
	// Rephrasing an already exhausted tool, or inventing another name, is not
	// progress. Give the model two chances to answer with existing evidence or
	// switch tools.
	limited, unresolved := len(calls) > 0, len(calls) > 0
	for _, a := range calls {
		limited = limited && a.Status == "limited"
		unresolved = unresolved && Unresolved(a)
	}
	if limited {
		h.Write([]byte("tool_call_budget_exceeded"))
	} else if unresolved {
		h.Write([]byte("tool_name_unresolved"))
	} else {
		for _, key := range keys {
			h.Write([]byte(key))
		}
		for _, a := range calls {
			h.Write([]byte(a.Status))
			if receipt := a.Receipt; receipt != nil {
				h.Write(receipt.ResultDigest)
			}
		}
	}
	for _, in := range inputs {
		if in.Role == "user" && in.Name == "" {
			state.LastProgress = ""
			state.Stalled = 0
			break
		}
	}
	current := hex.EncodeToString(h.Sum(nil))
	if state.LastProgress == current {
		state.Stalled++
	} else {
		state.LastProgress = current
		state.Stalled = 0
	}
	if limited || unresolved {
		return state.Stalled >= toolCallFeedbackLimit
	}
	return state.Stalled+1 >= toolCallRepeatLimit
}
