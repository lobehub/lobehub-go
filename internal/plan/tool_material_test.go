package plan

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestBuiltinToolMaterialAbsentOnFallback(t *testing.T) {
	for _, mode := range []string{"portable", "preview", "empty", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			p := baseline()
			p.Materials = []*v1.Material{
				{Kind: "instruction", Origin: "builtin-tools", Id: "rules", Required: true, Text: "private rules"},
				{Kind: "catalog", Origin: "builtin-tools", Id: "tools", Text: "private directory"},
			}
			h := []*v1.ModelMessage{prompt("u", "task")}
			c := &Compiler{AppendOnly: true}
			active := catalogCompile(t, c, p, h, "a")
			q := proto.CloneOf(p)
			in := Input{Plan: q, System: "obsolete private instructions", History: h, Prefix: active.Messages}
			switch mode {
			case "portable":
				in.Portable = true
			case "preview":
				in.Preview = true
				q.Route.Capabilities = []string{"text"}
			case "empty":
				q.Tools = nil
			case "invalid":
				q.Tools = []*v1.ToolDefinition{{Name: "  "}}
			}
			original := proto.CloneOf(q)
			result, err := c.Compile(in)
			if err != nil {
				t.Fatal(err)
			}
			if result.System != "" || len(result.Plan.Materials) != 0 || len(result.Plan.Tools) != 0 ||
				len(result.Messages) != 1 || !proto.Equal(result.Messages[0], h[0]) || !proto.Equal(q, original) {
				t.Fatal("inactive material leaked, changed the current prompt or mutated its sources")
			}
			if !slices.Contains(result.Changes, Change{Source: "builtin-tools", Kind: "omitted", Reason: "tools_unavailable"}) {
				t.Error("missing projection diagnostic")
			}
			if expected := Estimate(result.Plan, "", h); !proto.Equal(result.Estimate, expected) {
				t.Error("reserved tokens for omitted material")
			}
			if restored := catalogCompile(t, c, p, h, "b"); restored.Digest != active.Digest {
				t.Error("fallback permanently modified the authorized plan")
			}
		})
	}
}
