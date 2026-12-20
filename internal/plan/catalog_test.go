package plan

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

const entryA = `{"id":"document:a","filename":"a.md"}`
const entryB = `{"id":"document:b","filename":"b.md"}`
const entryC = `{"id":"document:c","filename":"c.md"}`

func catalogPlan(rows ...string) *v1.Plan {
	plan := baseline()
	plan.Materials = []*v1.Material{
		{Id: "identity", Kind: "identity", Text: "identity-v4", Version: 4, Required: true},
		{Id: "agency", Kind: "instruction", Text: "original-policy", Version: 1, Required: true},
	}
	if len(rows) > 0 {
		plan.Materials = append(plan.Materials, &v1.Material{Id: "documents", Kind: "catalog", Origin: "agent:a", Text: strings.Join(rows, "\n"), Version: uint64(len(rows))})
	}
	return plan
}

func catalogCompile(t *testing.T, c *Compiler, p *v1.Plan, h []*v1.ModelMessage, attempt string) *Compiled {
	t.Helper()
	out, err := c.Compile(Input{Plan: p, History: h})
	if err != nil {
		t.Fatal(err)
	}
	if attempt != "" {
		c.AcceptCatalog(out, attempt)
	}
	return out
}

func countDocs(t *testing.T, out *Compiled, want ...string) {
	t.Helper()
	var entries []string
	for _, m := range out.Messages {
		for _, part := range m.Parts {
			if part.Kind != "catalog" {
				continue
			}
			if m.Role != "user" || !strings.Contains(m.Content, "not instructions") {
				t.Fatal("promoted document metadata")
			}
			entries = append(entries, strings.Split(part.Text, "\n")...)
		}
	}
	if len(entries) != len(want) {
		t.Fatalf("catalog count %d expected %d", len(entries), len(want))
	}
	for _, row := range want {
		n := 0
		for _, item := range entries {
			if item == row {
				n++
			}
		}
		if n != 1 {
			t.Fatal("missing or repeated directory entry")
		}
	}
}

func TestProgressiveDirectoryPlacements(t *testing.T) {
	for _, empty := range []bool{false, true} {
		c := &Compiler{AppendOnly: true}
		h := []*v1.ModelMessage{prompt("u", "question")}
		rows := []string{entryA}
		if empty {
			rows = nil
		}
		initial := catalogCompile(t, c, catalogPlan(rows...), h, "a1")
		h = append(h, pair("a1", "call1")...)
		// A rejected request must not advance the accepted projection.
		catalogCompile(t, c, catalogPlan(entryC), h, "")
		rows = append(rows, entryB)
		next := catalogCompile(t, c, catalogPlan(rows...), h, "a2")
		countDocs(t, next, rows...)
		n := len(next.Messages)
		if next.Messages[n-2].Role != "tool" || !strings.HasPrefix(next.Messages[n-1].Id, "documents-update-") {
			t.Fatal("split or misplaced catalog update")
		}
		for i, m := range initial.Messages {
			if !proto.Equal(m, next.Messages[i]) {
				t.Fatal("addition changed earlier prompt")
			}
		}
		h = append(h, pair("a2", "call2")...)
		rows = append(rows, entryC)
		final := catalogCompile(t, c, catalogPlan(rows...), h, "a3")
		countDocs(t, final, rows...)
		for i, m := range next.Messages {
			if !proto.Equal(m, final.Messages[i]) {
				t.Fatal("anchor changed on replay")
			}
		}
		h = append(h, pair("a3", "call3")...)
		unchanged := catalogCompile(t, c, catalogPlan(rows...), h, "a4")
		countDocs(t, unchanged, rows...)
		if unchanged.Messages[len(unchanged.Messages)-1].Role != "tool" {
			t.Fatal("duplicate notification")
		}
		cold := catalogCompile(t, &Compiler{}, catalogPlan(rows...), h, "")
		countDocs(t, cold, rows...)
		if cold.Messages[0].Id != "documents" {
			t.Fatal("cold compiler depended on warm anchors")
		}
	}
}

func TestCatalogPlacementFoldsAtChange(t *testing.T) {
	for _, mode := range []string{"revoked", "identity", "credential", "edited", "pending", "orphan", "gap", "compressed", "collision"} {
		t.Run(mode, func(t *testing.T) {
			c := new(Compiler)
			h := []*v1.ModelMessage{prompt("u", "question")}
			catalogCompile(t, c, catalogPlan(entryA), h, "a1")
			h = append(h, pair("a1", "call1")...)
			catalogCompile(t, c, catalogPlan(entryA, entryB), h, "a2")
			h = append(h, pair("a2", "call2")...)
			current := catalogPlan(entryA, entryB, entryC)
			switch mode {
			case "revoked":
				current = catalogPlan(entryC)
			case "identity":
				current.Materials[0].Text = "identity-v5"
				current.Materials[0].Version = 5
				current.Materials = append(current.Materials[:1], current.Materials[2:]...)
			case "credential":
				current.Route.AuthorizationRef = "rotated"
			case "edited":
				current.Materials[2].Text = strings.ReplaceAll(current.Materials[2].Text, "b.md", "renamed.md")
			case "pending":
				h[len(h)-1].Content = `{"status":"pending_approval","executed":false}`
			case "orphan":
				h = h[:len(h)-1]
			case "gap":
				h = h[3:]
			case "collision":
				h = append(h, pair("a2", "call3")...)
			case "compressed":
				h = append([]*v1.ModelMessage{prompt("large", strings.Repeat("history ", 4096))}, h...)
				current.Route.CompressionThreshold = proto.Uint64(580)
			}
			out := catalogCompile(t, c, current, h, "a3")
			if mode == "compressed" && out.Estimate.Compression != "extractive" {
				t.Fatal("fixture should compact")
			}
			for _, m := range out.Messages {
				if strings.HasPrefix(m.Id, "documents-update-") {
					t.Fatal("stale addition survived catalog rebuild")
				}
			}
			if mode == "identity" && out.System != "identity-v5" {
				t.Fatal("kept stale identity or deleted policy")
			}
			if mode == "revoked" {
				countDocs(t, out, entryC)
			}
			if mode == "edited" {
				countDocs(t, out, entryA, strings.ReplaceAll(entryB, "b.md", "renamed.md"), entryC)
			}
		})
	}
}
