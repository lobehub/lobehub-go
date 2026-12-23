package rules

import (
	"errors"

	"github.com/lobehub/lobehub-go/internal/js"
)

func isFolded(message any) bool {
	role := get(message, "role")
	if role != "assistantGroup" && role != "supervisor" {
		return false
	}
	for _, child := range array(get(message, "children")) {
		if len(array(get(child, "tools"))) > 0 {
			return true
		}
	}
	return false
}

func isPending(row any) bool {
	return get(row, "role") == "tool" && get(row, "pluginIntervention", "status") == "pending"
}

// pendingInGroup rebuilds the tool rows that a group has folded.
func pendingInGroup(group any) []any {
	var rows []any
	for _, child := range array(get(group, "children")) {
		for _, tool := range array(get(child, "tools")) {
			if get(tool, "intervention", "status") != "pending" {
				continue
			}
			rows = append(rows, js.Obj(
				"id", get(tool, "result_msg_id"),
				"parentId", get(group, "id"),
				"plugin", js.AsObject(tool).Without("intervention", "result", "result_msg_id"),
				"pluginIntervention", get(tool, "intervention"),
				"role", "tool",
				"tool_call_id", get(tool, "id"),
			))
		}
	}
	return rows
}

// PendingRows returns the tool rows that wait for an approval and belong to the
// last assistant message with tool calls. Older ones no longer count.
func PendingRows(messages []any) []any {
	for i := len(messages) - 1; i >= 0; i-- {
		message := messages[i]
		if isFolded(message) {
			return pendingInGroup(message)
		}
		if get(message, "role") != "assistant" || len(array(get(message, "tool_calls"))) == 0 && len(array(get(message, "tools"))) == 0 {
			continue
		}
		var rows []any
		for _, row := range messages {
			if isPending(row) && same(get(row, "parentId"), get(message, "id")) {
				rows = append(rows, row)
			}
		}
		return rows
	}
	return nil
}

// Repark is what keeps waiting after some approvals of a batch were answered.
type Repark struct {
	Parent string
	Calls  []any
	// Supersedes is the batch the rows belong to, or nil when they have none:
	// batchId, operationId and toolCallIds.
	Supersedes *js.Object
}

// ReparkPending asks again for the approvals that are still open, or returns
// nil when there are none. Rows that do not form one batch are an error.
func ReparkPending(messages []any) (*Repark, error) {
	rows := PendingRows(messages)
	if len(rows) == 0 {
		return nil, nil
	}
	repark := &Repark{}
	ids := []any{}
	batch, operation := get(rows[0], "pluginIntervention", "batchId"), get(rows[0], "pluginIntervention", "operationId")
	hasBatch, whole := false, js.AsString(batch) != "" && js.AsString(operation) != ""
	for _, row := range rows {
		if parent := js.AsString(get(row, "parentId")); parent != "" {
			if repark.Parent != "" && repark.Parent != parent {
				return nil, errors.New("Cannot re-park interventions without one authoritative assistant owner")
			}
			repark.Parent = parent
		}
		if plugin := get(row, "plugin"); js.Truthy(plugin) {
			repark.Calls = append(repark.Calls, plugin)
		}
		rowBatch, rowOperation := get(row, "pluginIntervention", "batchId"), get(row, "pluginIntervention", "operationId")
		id := coalesce(get(row, "tool_call_id"), get(row, "plugin", "id"))
		hasBatch = hasBatch || js.Truthy(rowBatch) || js.Truthy(rowOperation)
		whole = whole && rowBatch == batch && rowOperation == operation && js.AsString(id) != ""
		ids = append(ids, id)
	}
	if repark.Parent == "" {
		return nil, errors.New("Cannot re-park interventions without one authoritative assistant owner")
	}
	if hasBatch {
		if !whole {
			return nil, errors.New("Cannot re-park a partial or mixed durable intervention batch")
		}
		repark.Supersedes = js.Obj("batchId", batch, "operationId", operation, "toolCallIds", ids)
	}
	return repark, nil
}

// PendingAtAbort returns every call that still waits for an approval, whatever
// turn it is from, and the row of each call that has one.
func PendingAtAbort(messages []any) (calls []any, rows map[string]string) {
	rows = map[string]string{}
	for _, message := range messages {
		var found []any
		if isFolded(message) {
			found = pendingInGroup(message)
		} else if isPending(message) {
			found = []any{message}
		}
		for _, row := range found {
			plugin := get(row, "plugin")
			if js.Truthy(plugin) {
				calls = append(calls, plugin)
			}
			if id, call := get(row, "id"), get(plugin, "id"); js.Truthy(id) && js.Truthy(call) {
				rows[js.String(call)] = js.String(id)
			}
		}
	}
	return calls, rows
}
