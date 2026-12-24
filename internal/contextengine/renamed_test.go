package contextengine

import (
	"context"
	"testing"
	"time"

	"github.com/lobehub/lobehub-go/internal/js"
)

func TestHistoryNamesARenamedToolAsItIsOffered(t *testing.T) {
	env := Env{Now: time.UnixMilli(1767323045000), LiteralMark: func() string { return "0123456789abcdef01234567" }}
	named := func(identifier string, renamed any) string {
		plugin := js.Obj("id", "call_1", "identifier", identifier, "apiName", "run", "arguments", "{}", "type", "builtin")
		out, err := Build(context.Background(), js.Obj(
			"model", "m", "provider", "openai", "renamedTools", renamed,
			"capabilities", js.Obj("isCanUseFC", true),
			"messages", []any{
				js.Obj("id", "1", "role", "user", "content", "go"),
				js.Obj("id", "2", "role", "assistant", "content", "", "tools", []any{plugin}),
				js.Obj("id", "3", "role", "tool", "content", "done", "tool_call_id", "call_1", "plugin", plugin),
				js.Obj("id", "4", "role", "user", "content", "again"),
			},
		), env)
		if err != nil {
			t.Fatal(err)
		}
		for _, message := range out.Messages {
			if calls := list(obj(message).Get("tool_calls")); len(calls) == 1 {
				return js.AsString(obj(obj(calls[0]).Get("function")).Get("name"))
			}
		}
		t.Fatalf("no call in %s", js.Stringify(out.Messages))
		return ""
	}
	table := js.Obj("lobe-calculator", "builtin-calculator", "lobe-skills", "builtin-skills")
	for _, tt := range []struct {
		identifier string
		renamed    any
		want       string
	}{
		{"lobe-calculator", table, "builtin-calculator____run"},
		{"builtin-calculator", table, "builtin-calculator____run"},
		{"lobe-other", table, "lobe-other____run"},
		// A LobeHub from before the table had renamed one tool.
		{"lobe-calculator", js.Undefined, "lobe-calculator____run"},
		{"lobe-skills", js.Undefined, "builtin-skills____run"},
	} {
		if got := named(tt.identifier, tt.renamed); got != tt.want {
			t.Errorf("%s: %s, want %s", tt.identifier, got, tt.want)
		}
	}
}

func TestAttachmentsAreReadByEitherName(t *testing.T) {
	for _, tool := range []string{"lobe-attachments", "builtin-attachments", "lobe-other"} {
		e := &engine{params: params{canUseFC: true, toolIDs: []any{tool}}}
		if _, err := e.stages(); err != nil {
			t.Fatal(err)
		}
		if e.canReadAttachment != (tool != "lobe-other") {
			t.Errorf("%s: %v", tool, e.canReadAttachment)
		}
	}
}
