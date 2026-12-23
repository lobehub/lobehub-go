package plan

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func baseline() *v1.Plan {
	return &v1.Plan{Generation: 1, Route: &v1.Route{Provider: "p", Model: "m", RouteRef: "r", ReservedOutput: 1024, ContextWindow: 65536, Capabilities: []string{"text", "tools", "reasoning", "signatures"}}, Versions: &v1.Versions{Policy: 1}, Budget: &v1.Budget{MaxRuns: 50}, Tools: []*v1.ToolDefinition{{Name: "read", SchemaJson: "{}"}}}
}
func prompt(id, body string) *v1.ModelMessage {
	return &v1.ModelMessage{Id: id, Role: "user", Content: body}
}
func pair(id, call string) []*v1.ModelMessage {
	return []*v1.ModelMessage{{Role: "assistant", Id: id, ToolCalls: []*v1.ToolCall{{Id: call, Name: "read", ArgumentsJson: "{}"}}}, {Role: "tool", Id: "res-" + id, ParentId: id, ToolCallId: call, Content: "value-" + id}}
}
func compile(t *testing.T, in Input) *Compiled {
	t.Helper()
	o, err := new(Compiler).Compile(in)
	if err != nil {
		t.Fatal(err)
	}
	return o
}
func TestCallPairingReordersAndScopes(t *testing.T) {
	a := pair("first", "repeated")
	b := pair("second", "repeated")
	b[0].ToolCalls = append(b[0].ToolCalls, &v1.ToolCall{Id: "☃", Name: "read", ArgumentsJson: "{}"})
	h := append(a, b[0], &v1.ModelMessage{Role: "tool", ToolCallId: "☃", Content: ""}, b[1])
	in := Input{Plan: baseline(), History: h}
	out := compile(t, in)
	m := out.Messages
	if len(m) != 5 || m[3].Content != "value-second" || m[4].Content != "" || m[2].ToolCalls[0].Id != m[3].ToolCallId || m[2].ToolCalls[1].Id != m[4].ToolCallId || !validName.MatchString(m[4].ToolCallId) || m[3].ToolCallId == "repeated" || b[0].ToolCalls[1].Id != "☃" {
		t.Fatal(m)
	}
	if compile(t, in).Digest != out.Digest {
		t.Fatal("unstable aliases")
	}
}
func TestUntrustedToolHistory(t *testing.T) {
	for _, what := range []string{"orphan", "truncated", "ambiguous", "text", "missing", "cross-parent"} {
		t.Run(what, func(t *testing.T) {
			h := pair("parent", "id")
			p := baseline()
			switch what {
			case "orphan":
				h = h[1:]
			case "truncated":
				h[0].ToolCalls[0].ArgumentsJson = "{"
			case "ambiguous":
				h[0].ToolCalls = append(h[0].ToolCalls, proto.CloneOf(h[0].ToolCalls[0]))
			case "text":
				p.Route.Capabilities = []string{"text"}
			case "missing":
				h = h[:1]
			case "cross-parent":
				h[1].ParentId = "other"
			}
			out := compile(t, Input{Plan: p, History: h})
			if what == "missing" {
				if len(out.Messages) != 2 || out.Messages[1].ToolCallId != "id" || !strings.Contains(out.Messages[1].Content, "interrupted") {
					t.Fatal(out.Messages)
				}
				return
			}
			for _, m := range out.Messages {
				if m.ToolCallId != "" || len(m.ToolCalls) > 0 || m.Role != "user" || !strings.Contains(m.Content, "Historical tool data") {
					t.Fatal(m)
				}
			}
		})
	}
}
func TestPrivateFieldsDoNotCrossAnInterveningRoute(t *testing.T) {
	p := baseline()
	a := &v1.ModelMessage{Role: "assistant", Content: "answer", Id: "a", Signature: "secret", Reasoning: "hidden", Provider: "p", RouteRef: "r"}
	b := proto.CloneOf(a)
	b.Id = "b"
	b.RouteRef = "b"
	c := proto.CloneOf(a)
	c.Id = "c"
	h := []*v1.ModelMessage{a, b, c}
	out := compile(t, Input{History: h, Plan: p})
	if out.Messages[0].Signature != "" || out.Messages[0].Reasoning != "" || out.Messages[1].Signature != "" || out.Messages[2].Signature != "secret" || a.Signature != "secret" {
		t.Fatal(out.Messages)
	}
	out = compile(t, Input{History: h, Plan: p, PrivateFrom: len(h)})
	if strings.Contains(fmt.Sprint(out.Messages), "secret") {
		t.Fatal("reused after route change")
	}
}
func TestMediaPermissionsAndReadOnlyPreview(t *testing.T) {
	p := baseline()
	m := prompt("first", "task")
	part := &v1.Material{Id: "file", Kind: "file", Text: "image.png", AttachmentRef: "file", MediaType: "image/png", Required: true}
	m.Parts = []*v1.Material{part}
	in := Input{History: []*v1.ModelMessage{m}, Plan: p}
	if part := compile(t, in).Messages[0].Parts[0]; part.AttachmentRef != "" || part.Text != omittedMedia("image") {
		t.Fatal("kept unavailable reference", part)
	}
	// Material bound to another route is private there and still required here.
	part.Provider, part.RouteRef = "other", "other"
	if _, err := new(Compiler).Compile(in); !errors.Is(err, ErrRequiredMaterial) {
		t.Fatal(err)
	}
	in.Preview = true
	if !slices.Contains(compile(t, in).Estimate.Unknown, "required_material") {
		t.Fatal("preview hid missing media")
	}
	in.Preview = false
	part.Provider, part.RouteRef, part.Required = "", "", false
	p.Route.Capabilities = append(p.Route.Capabilities, "image")
	if compile(t, in).Estimate.Media != 1 {
		t.Fatal("image lost")
	}
	part.Provider = "other"
	if compile(t, in).Messages[0].Parts[0].AttachmentRef != "" {
		t.Fatal("private attachment crossed route")
	}
}
func TestMaterialUpdatesAndColdRebuild(t *testing.T) {
	p := baseline()
	p.Materials = []*v1.Material{{Id: "a", Kind: "identity", Text: "old", Version: 1}, {Id: "b", Kind: "directory", Text: "no", Version: 1}, {Id: "a", Kind: "identity", Text: "latest", Version: 2}, {Id: "b", Kind: "directory", Text: "", Version: 2}, {Id: "r", Kind: "knowledge", Text: "untrusted"}}
	c := Compiler{AppendOnly: true}
	in := Input{Plan: p, History: []*v1.ModelMessage{prompt("first", "hello")}}
	out, err := c.Compile(in)
	if err != nil || out.System != "latest" || out.Messages[0].Role != "user" || out.Messages[0].Parts[0].Text != "untrusted" {
		t.Fatal(out, err)
	}
	in.History = append(in.History, pair("next", "id")...)
	next, err := c.Compile(in)
	if err != nil || next.Reused != 1 || compile(t, in).Digest != next.Digest {
		t.Fatal("incremental mismatch", err)
	}
	in.History[0] = prompt("first", "edited")
	edited, err := c.Compile(in)
	if err != nil || edited.Reused != 0 || edited.Digest == next.Digest || compile(t, in).Digest != edited.Digest {
		t.Fatal("stale history", err)
	}
	p.Versions.Authorization++
	again, err := c.Compile(in)
	if err != nil || again.Reused != 0 || again.Digest == edited.Digest {
		t.Fatal("stale permission")
	}
}

// The local count is an estimate. Only the host shortens a history, and only
// the provider can say that a request does not fit.
func TestLongHistoryIsSentWhole(t *testing.T) {
	p := baseline()
	p.Route.ContextWindow, p.Route.CompressionThreshold = 1524, proto.Uint64(100)
	h := pair("old", "call")
	h[1].Content = strings.Repeat("中🙂", 2000)
	h = append(h, prompt("task", "instructions"))
	out := compile(t, Input{Plan: p, History: h})
	if len(out.Messages) != 3 || out.Messages[1].Content != h[1].Content || len(out.Changes) != 0 {
		t.Fatal("changed a request that exceeds the estimated window")
	}
	if out.Estimate.Input <= out.Estimate.Budget || out.Estimate.Compression != "may_compress" {
		t.Fatal("the estimate no longer reports the excess", out.Estimate)
	}
}
