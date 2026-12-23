package rules

import "github.com/lobehub/lobehub-go/internal/js"

const (
	// AbortedText fills the row of a call that the user stopped.
	AbortedText = "Tool execution was aborted by user."

	blockedText   = "Blocked by security/privacy."
	blockedReason = "blocked_by_security_privacy"
)

// IsBlocked reports a tool result that was refused before the tool ran.
func IsBlocked(result *js.Object) bool {
	state := js.AsObject(result.Get("state"))
	return state.Get("type") == "blocked" && state.Get("phase") != "afterToolCall"
}

// ResultMetadata is what a tool row remembers about its result.
func ResultMetadata(result *js.Object) *js.Object {
	metadata := js.Obj(
		"toolExecutionTimeMs", coalesce(result.Get("executionTime"), 0.0),
		"toolResultStop", coalesce(result.Get("stop"), false),
		"toolResultSuccess", result.Get("success"),
	)
	if work := result.Get("workRegistration"); js.Truthy(work) {
		metadata.Set("toolWorkRegistration", work)
	}
	return metadata
}
