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

// ActionKey is used only for matching pending proposals in this cause and
// authority. It cannot grant permission or reuse a completed side effect.
func ActionKey(call *v1.ToolCall, def *v1.ToolDefinition) (string, error) {
	if def == nil || call == nil || call.Name != def.Name {
		return "", ErrCalls
	}
	return callKey(call, def.Target, def.Executor, def.Version, def.Scopes)
}

func callKey(call *v1.ToolCall, target, executor string, version uint64, binding any) (string, error) {
	if call.GetName() == "" || call.Id == "" || len(call.Id) > 512 || len(call.ArgumentsJson) > 1<<20 {
		return "", ErrCalls
	}
	decoder := json.NewDecoder(strings.NewReader(call.ArgumentsJson))
	decoder.UseNumber()
	args, err := value(decoder, 0)
	if err != nil {
		return "", ErrCalls
	}
	if _, ok := args.(map[string]any); !ok {
		return "", ErrCalls
	}
	if _, err = decoder.Token(); err != io.EOF {
		return "", ErrCalls
	}
	raw, err := json.Marshal([]any{call.Name, target, executor, version, binding, args})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// ProgressKeys never authorize execution. A receipt may arrive after the
// host has removed or replaced the declaration. Compare the actual registered
// proposals and their frozen versions, independent of today's tool catalog.
func ProgressKeys(actions []*v1.Action) ([]string, error) {
	keys := make([]string, len(actions))
	for i, action := range actions {
		p := action.GetProposal()
		if p == nil {
			return nil, ErrCalls
		}
		key, err := callKey(p.Call, p.Target, action.Executor, p.DefinitionVersion, p.DeviceOwnerId)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return keys, nil
}

// Dependencies are provider call IDs in the same attempt. Only earlier
// calls are valid, giving a deterministic DAG and no ambiguous cycles.
func Validate(calls []*v1.ToolCall, defs map[string]*v1.ToolDefinition) ([]string, error) {
	if len(calls) == 0 || len(calls) > ToolCallBurstLimit {
		return nil, ErrCalls
	}
	seen := map[string]bool{}
	keys := make([]string, 0, len(calls))
	for _, call := range calls {
		if seen[call.GetId()] {
			return nil, ErrCalls
		}
		key, err := ActionKey(call, defs[call.GetName()])
		if err != nil {
			return nil, err
		}
		parents := map[string]bool{}
		for _, id := range call.DependsOn {
			if !seen[id] || parents[id] {
				return nil, ErrCalls
			}
			parents[id] = true
		}
		seen[call.Id] = true
		keys = append(keys, key)
	}
	return keys, nil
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
		if def == nil || def.Target != p.Target || def.Version != p.DefinitionVersion || def.Executor != a.Executor {
			return nil, ErrCalls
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
	// Rephrasing an already exhausted tool is not progress. Give the
	// model two chances to answer with existing evidence or switch tools.
	allLimited := len(calls) > 0
	for _, a := range calls {
		if a.Status != "limited" {
			allLimited = false
			break
		}
	}
	if allLimited {
		h.Write([]byte("tool_call_budget_exceeded"))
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
	if allLimited {
		return state.Stalled >= toolCallFeedbackLimit
	}
	return state.Stalled+1 >= toolCallRepeatLimit
}
