package provider

import (
	"regexp"
	"slices"
	"strings"

	"github.com/lobehub/lobehub-go/internal/js"
)

// Vendors whose Chat Completions streams need their own reading.

// qwenChat is QwenAIStream. It has no stage for errors in the stream, so one
// ends the reading with the error LobeHub trips over.
var qwenChat = &chatReader{
	chunk: func(s *modelStream, chunk any) { s.send(s.qwenChunk(chunk)...) },
	failed: func(s *modelStream, e *ModelError) {
		if s.aborted(e) {
			return
		}
		throw("TypeError", "Cannot read properties of undefined (reading '0')")
	},
	alwaysTimed: true,
}

func (s *modelStream) qwenChunk(chunk any) []Event {
	s.index++
	list := get(chunk, "choices")
	usage := get(chunk, "usage")
	event := func(kind string, data any) Event { return textEvent(kind, get(chunk, "id"), data) }
	if choices, ok := js.AsArray(list); ok && len(choices) == 0 && js.Truthy(usage) {
		record := js.AsObject(usage).Clone()
		for _, key := range []string{"completion_tokens_details", "prompt_tokens_details"} {
			record.Set(key, js.Or(record.Get(key), js.Obj()))
		}
		return []Event{s.usageEvent(event, record)}
	}
	item := get(list, "0")
	if !js.Truthy(item) {
		return []Event{event("data", chunk)}
	}
	delta := get(item, "delta")
	if parts, ok := js.AsArray(maybe(delta, "content")); ok {
		if len(parts) == 0 {
			throw("TypeError", "Cannot convert undefined or null to object")
		}
		for key, value := range js.AsObject(parts[0]).All() {
			if key == "image" {
				value = "![image](" + js.ToString(value) + ")"
			}
			return []Event{event("text", value)}
		}
		throw("TypeError", "undefined is not iterable (cannot read property Symbol(Symbol.iterator))")
	}
	if calls := maybe(delta, "tool_calls"); js.Truthy(calls) {
		return []Event{event("tool_calls", s.toolDeltas(items(calls, "item.delta.tool_calls", "map"), true))}
	}
	var billed []Event
	if js.Truthy(usage) {
		billed = []Event{event("usage", s.openAIUsage(usage))}
	}
	finish := get(item, "finish_reason")
	if js.Truthy(finish) {
		if billed != nil {
			s.completed.UsageMissing = nil
		} else {
			s.usageMissing(finish, get(chunk, "id"))
		}
	}
	if js.Truthy(delta) && has(delta, "reasoning_content") {
		if text, _ := get(delta, "reasoning_content").(string); text != "" {
			return []Event{event("reasoning", text)}
		}
	}
	if text, ok := maybe(delta, "content").(string); ok {
		if !js.Truthy(finish) {
			return []Event{event("text", text)}
		}
		return append([]Event{event("text", text)}, billed...)
	}
	if js.Truthy(finish) {
		if billed != nil {
			return billed
		}
		return []Event{event("stop", finish)}
	}
	if maybe(delta, "content") == nil {
		return []Event{event("data", delta)}
	}
	return []Event{event("data", js.Obj("delta", delta, "id", get(chunk, "id"), "index", get(item, "index")))}
}

// zhipuChat repairs tool call deltas first: GLM numbers them -1, and some
// relays send placeholders before the real call.
var zhipuChat = &chatReader{
	chunk: func(s *modelStream, chunk any) {
		chunk = repairToolDeltas(chunk)
		s.recordCost(chunk)
		s.send(s.chatChunk(chunk)...)
	},
	failed:      openAIChat(nil).failed,
	alwaysTimed: true,
}

func repairToolDeltas(chunk any) any {
	choice := any(js.Undefined)
	if choices := get(chunk, "choices"); js.Truthy(choices) {
		choice = get(choices, "0")
	}
	if !js.Truthy(choice) {
		return chunk
	}
	delta := get(choice, "delta")
	calls, ok := js.AsArray(maybe(delta, "tool_calls"))
	if !ok {
		return chunk
	}
	calls = filter(calls, func(call any) bool {
		function := get(call, "function")
		return js.Truthy(get(call, "id")) || js.Truthy(maybe(function, "name")) || js.Truthy(maybe(function, "arguments"))
	})
	fixed := js.Obj()
	if len(calls) > 0 {
		for i, call := range calls {
			index := get(call, "index")
			if js.ToNumber(index) < 0 {
				index = float64(i)
			}
			calls[i] = js.AsObject(call).With("index", index)
		}
		fixed = js.AsObject(delta).With("tool_calls", calls)
	}
	return js.AsObject(chunk).With("choices", []any{js.AsObject(choice).With("delta", fixed)})
}

var azureHost = regexp.MustCompile(`^(https://)([^.]+)(\.(?:openai\.azure\.com|cognitiveservices\.azure\.com).*)$`)

func maskAzure(address string) string { return azureHost.ReplaceAllString(address, "${1}***${3}") }

// azureFailure is LobeAzureOpenAI.handleError.
func azureFailure(r *reading, e *ModelError) *Failure {
	body, kind, message, status := e.plain(), "AgentRuntimeError", e.Message, 0
	if e.api && js.Truthy(maybe(e.body, "code")) {
		body, kind, status = e.object(), "ProviderBizError", e.status
		if text, ok := maybe(e.body, "message").(string); ok {
			message = text
		}
	}
	if refined := refineError(kind, message, "azure", status); refined != "" {
		kind = refined
	}
	clean := js.AsObject(sanitized(body))
	if model := js.Coalesce(r.deployment, r.model); clean.Get("code") == "DeploymentNotFound" && js.Truthy(model) && !js.Truthy(clean.Get("deployId")) {
		clean.Set("deployId", model)
	}
	return &Failure{
		Type: kind, Name: e.Name, Message: e.Message,
		Detail: js.Obj("endpoint", maskAzure(r.address), "error", clean, "errorType", kind, "provider", "azure"),
	}
}

var sensitiveFields = []string{
	"request", "headers", "authorization", "apikey", "api-key", "ocp-apim-subscription-key", "x-api-key", "bearer",
	"token", "auth", "credential", "key", "secret", "password", "config", "options",
}

// sanitized is sanitizeError: the value without fields that could hold a credential.
func sanitized(value any) any {
	switch v := value.(type) {
	case []any:
		return mapped(v, sanitized)
	case *js.Object:
		out := js.Obj()
		for key, item := range v.All() {
			if !slices.Contains(sensitiveFields, strings.ToLower(key)) {
				out.Set(key, sanitized(item))
			}
		}
		return out
	}
	return value
}
