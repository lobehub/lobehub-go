package rules

import (
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

func orNull(o *js.Object) any {
	if o == nil {
		return nil
	}
	return o
}

func TestMessages(t *testing.T) {
	compare(t, "messages", map[string]answer{
		"todos":          func(in *js.Object) (any, error) { return orNull(LatestTodos(messagesOf(in), testNow)), nil },
		"normalizeTodos": func(in *js.Object) (any, error) { return orNull(NormalizeTodos(in.Get("value"), testNow)), nil },
		"activations": func(in *js.Object) (any, error) {
			return js.Obj("skills", list(ActivatedSkills(messagesOf(in))), "tools", list(ActivatedTools(messagesOf(in)))), nil
		},
		"hasHistory": func(in *js.Object) (any, error) {
			return HasToolHistory(messagesOf(in), js.AsString(in.Get("identifier")), stringsOf(in.Get("apis"))), nil
		},
		"streaks": func(in *js.Object) (any, error) {
			calls, out := array(in.Get("calls")), []any{}
			streaks := TodoStreaks(calls, messagesOf(in))
			for _, call := range calls {
				if streak, ok := streaks[js.AsString(get(call, "id"))]; ok {
					out = append(out, float64(streak))
				} else {
					out = append(out, nil)
				}
			}
			return out, nil
		},
		"discovery": func(in *js.Object) (any, error) {
			previews, shown, seen := []any{}, []any{}, new(Discoveries)
			for _, result := range array(in.Get("results")) {
				previews = append(previews, PreviewDiscovery(js.AsObject(result), in.Get("skillsTool") == true))
				shown = append(shown, seen.Show(js.AsObject(result), in.Get("blocked") == true, in.Get("skillsTool") == true))
			}
			return js.Obj("previews", previews, "shown", shown), nil
		},
		"unlock": func(in *js.Object) (any, error) {
			var results []ToolDone
			for _, item := range array(in.Get("results")) {
				results = append(results, ToolDone{js.AsObject(get(item, "call")), js.AsObject(get(item, "result"))})
			}
			activated, discovered := Unlock(js.AsObject(in.Get("state")), results, 7)
			return js.Obj("activated", list(activated), "discovered", orNull(discovered)), nil
		},
		"row": func(in *js.Object) (any, error) {
			return ToolRow(js.AsObject(in.Get("call")), js.AsObject(in.Get("result")), in.Get("refused") == true), nil
		},
		"event": func(in *js.Object) (any, error) { return EventResult(in), nil },
		"replay": func(in *js.Object) (any, error) {
			result, err := StoredResult(js.AsObject(in.Get("row")), "c1")
			return orNull(result), err
		},
		"display": func(in *js.Object) (any, error) { return WithoutWork(in), nil },
		"refused": func(in *js.Object) (any, error) {
			step := Step{Reason: "why", Text: js.AsString(in.Get("text")), TextByCall: map[string]string{}}
			for id, own := range js.AsObject(in.Get("own")).All() {
				step.TextByCall[id] = js.AsString(own)
			}
			var note any
			if content, ok := NotedReply(js.AsObject(in.Get("reply")), js.AsString(in.Get("note"))); ok {
				note = content
			}
			result := RefusedResult(step, in.Get("call"))
			return js.Obj("note", note, "result", js.Obj("content", result.Get("content"), "error", result.Get("error"), "state", result.Get("state"))), nil
		},
		"aborted": func(in *js.Object) (any, error) { return AbortedRow(in), nil },
	})
}
