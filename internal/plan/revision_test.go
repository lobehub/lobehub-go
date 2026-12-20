package plan

import (
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func TestEditedMiddleBreaksSignedContinuation(t *testing.T) {
	for _, kind := range []string{"summary", "excerpt"} {
		t.Run(kind, func(t *testing.T) {
			p := baseline()
			p.Route.ContextWindow = 2224
			body := strings.Repeat("x", 8000) + "one" + strings.Repeat("x", 8000)
			h := []*v1.ModelMessage{prompt("old", body)}
			mutated := 0
			if kind == "excerpt" {
				h = pair("old", "call")
				h[1].Content = body
				mutated = 1
			}
			in := Input{Plan: p, History: append(h, prompt("latest", "current task"))}
			warm := Compiler{AppendOnly: true}
			first, err := warm.Compile(in)
			if err != nil || first.Estimate.Compression != "extractive" || (kind == "summary") != (len(first.Covered) > 0) {
				t.Fatalf("unexpected first compression: %v", err)
			}
			in.PrivateFrom = first.PrivateFrom
			in.Prefix = first.Messages
			in.History = append(in.History, signedExchange("reply")...)
			before, err := warm.Compile(in)
			if err != nil || before.Messages[len(before.Messages)-2].Signature != "opaque" {
				t.Fatalf("unchanged source invalidated signature: %v", err)
			}
			edit := proto.CloneOf(in.History[mutated])
			edit.Content = strings.Replace(body, "one", "two", 1)
			in.History[mutated] = edit
			after, err := warm.Compile(in)
			if err != nil || after.Messages[mutated].Content != before.Messages[mutated].Content {
				t.Fatalf("test requires identical visible extracts: %v", err)
			}
			if before.Digest == after.Digest || after.Messages[len(after.Messages)-2].Signature != "" || after.Messages[mutated].Version == before.Messages[mutated].Version {
				t.Fatal("an edit outside the excerpt reused a stale signed prefix")
			}
			var recorded bool
			for _, change := range after.Changes {
				if change.Source == after.Messages[mutated].Id && change.Version == after.Messages[mutated].Version && change.Version != "" {
					recorded = true
				}
			}
			if !recorded {
				t.Fatal("the transformation omitted its coverage version")
			}
			if cold := compile(t, in); cold.Digest != after.Digest {
				t.Fatal("warm and cold rebuilds disagree")
			}
		})
	}
}

func TestMaterialVersionsAreOpaqueAcrossCompactionAndRouteChanges(t *testing.T) {
	p := baseline()
	p.Route.ContextWindow = 2200
	identity := &v1.Material{Id: "identity", Origin: "agent", Kind: "identity", Text: "identity old", Version: 789}
	rules := &v1.Material{Id: "rules", Origin: "agent", Kind: "instruction", Text: "obsolete rule", Version: 990}
	paper := &v1.Material{Id: "paper", Origin: "document", Kind: "knowledge", Text: "revoked material", Version: 726}
	p.Materials = []*v1.Material{identity, rules, paper}
	h := []*v1.ModelMessage{prompt("old", strings.Repeat("history ", 1800)), prompt("latest", "current task")}
	warm := Compiler{AppendOnly: true}
	var previous string
	for i, provider := range []string{"p", "other", "p"} {
		if i == 1 {
			for _, m := range []*v1.Material{identity, rules, paper} {
				next := proto.CloneOf(m)
				next.Version = 48
				next.Text = ""
				if m == identity {
					next.Text = "identity new"
				}
				p.Materials = append(p.Materials, next)
			}
		}
		p.Route.Provider = provider
		p.Versions.Instructions++
		in := Input{Plan: p, History: h}
		got, err := warm.Compile(in)
		if err != nil || got.Estimate.Compression != "extractive" || previous == got.Digest {
			t.Fatalf("failed rebuild: %v", err)
		}
		previous = got.Digest
		if i == 0 {
			continue
		}
		if got.System != "identity new" || len(got.Plan.Materials) != 1 || strings.Contains(got.Messages[0].Content, "paper") {
			t.Fatal("old instruction or revoked material survived a lower-valued revision")
		}
		current := proto.CloneOf(p)
		current.Materials = []*v1.Material{p.Materials[3]}
		in.Plan = current
		if full := compile(t, in); full.Digest != got.Digest {
			t.Fatal("current effective snapshot differs from accumulated changes")
		}
	}
}
