package plan

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// A hit must produce the same aliases as a cold rebuild. An appended result
// changes the last exchange, even when the assistant pointer is unchanged.
func TestProjectionReuseAtBranchBoundary(t *testing.T) {
	route := &v1.Route{Model: "m", Provider: "p", RouteRef: "r", ContextWindow: 65536, ReservedOutput: 1024, Capabilities: []string{"text", "tools", "signatures"}}
	cache := Compiler{AppendOnly: true}
	input := func(history []*v1.ModelMessage) Input {
		p := baseline()
		p.Route = route
		return Input{Plan: p, History: history}
	}
	project := func(history []*v1.ModelMessage) []*v1.ModelMessage {
		t.Helper()
		out, err := cache.Compile(input(history))
		if err != nil {
			t.Fatal(err)
		}
		return out.Messages
	}
	call := func(id string) *v1.ModelMessage {
		return &v1.ModelMessage{Role: "assistant", Id: id, Provider: "p", RouteRef: "r", Signature: "private", ToolCalls: []*v1.ToolCall{{Id: "same", Name: "read", ArgumentsJson: "{}"}}}
	}
	result := func(id string) *v1.ModelMessage {
		return &v1.ModelMessage{Role: "tool", Id: "res-" + id, ParentId: id, ToolCallId: "same", Content: "ok-" + id}
	}
	history := []*v1.ModelMessage{call("first"), result("first"), call("next")}
	partial := project(history)
	if len(partial) != 4 || partial[0].Signature != "private" || partial[2].Signature != "" || partial[3].ToolCallId == "same" {
		t.Fatal("private projection or alias leaked across exchanges")
	}
	history = append(history, result("next"))
	full := project(history)
	if len(full) != 4 || full[0] != partial[0] || full[2] == partial[2] || full[3].Content != "ok-next" || full[3].ToolCallId != partial[3].ToolCallId {
		t.Fatal("did not replace just the incomplete exchange")
	}
	if full[2].ToolCalls[0].Id != full[3].ToolCallId || history[2].ToolCalls[0].Id != "same" || history[2].Signature != "private" {
		t.Fatal("mutated original calls or broke pairing")
	}
	route.RouteRef = "other"
	changed := project(history)
	if changed[0].Signature != "" || changed[0] == full[0] {
		t.Fatal("reused private material on a different route")
	}
	route.Capabilities = []string{"text"}
	before := project(history)
	for _, m := range before {
		if len(m.ToolCalls) != 0 || m.ToolCallId != "" || m.Role != "user" {
			t.Fatal("projected an unsupported native exchange")
		}
	}
	history = append(history, &v1.ModelMessage{Role: "user", Id: "required", Parts: []*v1.Material{{Kind: "image", Required: true, AttachmentRef: "asset", Provider: "elsewhere", RouteRef: "elsewhere"}}})
	if _, err := cache.Compile(input(history)); !errors.Is(err, ErrRequiredMaterial) {
		t.Fatal("required private material was silently dropped")
	}
	flat := project(history[:4])
	if !proto.Equal(flat[0], before[0]) {
		t.Fatal("failed request changed projection")
	}
}
