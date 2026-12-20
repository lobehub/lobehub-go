package plan

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func signedExchange(call string) []*v1.ModelMessage {
	h := pair("signed", call)
	h[0].Provider, h[0].RouteRef = "p", "r"
	h[0].Content, h[0].Signature, h[0].Reasoning = "answer", "opaque", "hidden"
	h[0].ToolCalls[0].Signature = "call-opaque"
	return h
}

func TestRouteMaterialCannotSurviveWarmCompaction(t *testing.T) {
	p := baseline()
	p.Route.ContextWindow = 1900
	p.Materials = []*v1.Material{
		{Id: "portable", Kind: "identity", Text: "active identity"},
		{Id: "rule", Kind: "instruction", Text: "private rules", Provider: "p", RouteRef: "r"},
		{Id: "catalog", Kind: "catalog", Text: "private catalog", Provider: "p", RouteRef: "r"},
	}
	h := []*v1.ModelMessage{prompt("old", strings.Repeat("history ", 1400)), prompt("last", "task")}
	c := &Compiler{AppendOnly: true}
	first := catalogCompile(t, c, p, h, "a")
	b := proto.CloneOf(p)
	b.Route.RouteRef = "rotated"
	out := catalogCompile(t, c, b, h, "b")
	if out.System != "active identity" || len(out.Plan.Materials) != 1 || out.Estimate.Compression != "extractive" {
		t.Fatal("stale scoped material or unexpected test history")
	}
	for _, id := range []string{"rule", "catalog"} {
		if !slices.Contains(out.Changes, Change{Source: id, Kind: "omitted", Reason: "private_route"}) {
			t.Fatal("missing exclusion reason", id)
		}
	}
	b.Materials = b.Materials[:1]
	if cold := compile(t, Input{Plan: b, History: h}); cold.Digest != out.Digest {
		t.Fatal("warm projection differs from a clean authorized rebuild")
	}
	if restored := catalogCompile(t, c, p, h, "again"); restored.Digest != first.Digest {
		t.Fatal("prior route projection changed the canonical source")
	}
}

func TestFreshResponseCanContinueFromExactCompactedPrefix(t *testing.T) {
	p := baseline()
	p.Route.ContextWindow = 1800
	first := Input{Plan: p, History: []*v1.ModelMessage{prompt("old", strings.Repeat("earlier ", 6000)), prompt("now", "task")}}
	ready := compile(t, first)
	if ready.Estimate.Compression != "extractive" {
		t.Fatal("expected an initial compacted prefix")
	}
	first.History = append(first.History, signedExchange("id")...)
	first.PrivateFrom = ready.PrivateFrom
	first.Prefix = ready.Messages
	next := compile(t, first)
	if next.Messages[len(next.Messages)-2].Signature != "opaque" {
		t.Fatal("unchanged compacted prefix rejected its own response")
	}
	first.History[0] = prompt("old", strings.Repeat("edited ", 6000))
	changed := compile(t, first)
	if changed.Messages[len(changed.Messages)-2].Signature != "" {
		t.Fatal("changed summary revived stale provider state")
	}
}

func TestSignedHistoryRequiresUnchangedPrefixAndCall(t *testing.T) {
	for _, scenario := range []string{"same", "alias", "missing", "compression", "cutoff"} {
		t.Run(scenario, func(t *testing.T) {
			p := baseline()
			h := signedExchange("id")
			in := Input{Plan: p}
			switch scenario {
			case "alias":
				h = signedExchange("unsupported id")
			case "missing":
				h = h[:1]
			case "compression":
				p.Route.ContextWindow = 1800
				in.History = append(in.History, prompt("old", strings.Repeat("earlier ", 6000)), prompt("now", "task"))
			case "cutoff":
				in.PrivateFrom = len(h)
			}
			in.History = append(in.History, h...)
			out := compile(t, in)
			lead := out.Messages[len(out.Messages)-2]
			if lead.Content != "answer" || len(lead.ToolCalls) != 1 || lead.ToolCalls[0].Id != out.Messages[len(out.Messages)-1].ToolCallId {
				t.Fatal("visible response or call pair lost")
			}
			complete := lead.Signature == "opaque" && lead.Reasoning == "hidden" && lead.ToolCalls[0].Signature == "call-opaque"
			clean := lead.Signature == "" && lead.Reasoning == "" && lead.ToolCalls[0].Signature == ""
			if scenario == "same" && !complete || scenario != "same" && !clean {
				t.Fatal("private state did not follow exact signed prefix")
			}
			if h[0].Signature != "opaque" || h[0].ToolCalls[0].Signature != "call-opaque" {
				t.Fatal("canonical history mutated")
			}
		})
	}
}
