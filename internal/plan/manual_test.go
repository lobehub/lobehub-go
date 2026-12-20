package plan

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func manualInput() Input {
	p := baseline()
	h := append([]*v1.ModelMessage{prompt("old", strings.Repeat("first request ", 280))}, pair("read", "call")...)
	h[2].Content = "old output " + strings.Repeat("part ", 1100)
	p.ManualCompactThrough = "res-read"
	h = append(h, prompt("latest", "preserve this"), &v1.ModelMessage{Id: "tail", Role: "assistant", Content: "current"})
	return Input{Plan: p, History: h}
}

func TestManualPreviewFollowsTheSpineAndRebuildsOnEdits(t *testing.T) {
	in := manualInput()
	in.Preview = true
	preview := compile(t, in)
	r := preview.Estimate.ManualCompaction
	if r == nil || r.MessageCount != 3 || r.FirstMessageId != "old" || r.LastMessageId != "res-read" || r.BeforeTokens != preview.Raw || r.AfterTokens != preview.Estimate.Input || r.AfterTokens >= r.BeforeTokens {
		t.Fatal(preview.Estimate)
	}
	c := &Compiler{AppendOnly: true}
	in.Preview = false
	sent, err := c.Compile(in)
	if err != nil || !proto.Equal(preview.Estimate, sent.Estimate) || !slices.Equal(sent.Covered, []string{"old", "read", "res-read"}) || len(sent.Messages) != 3 || !strings.Contains(sent.Messages[0].Content, "old output") || sent.Messages[1].Content != "preserve this" {
		t.Fatal(err, sent)
	}
	before := sent.Messages[0]
	in.History = append(in.History, prompt("next", "after the boundary"))
	reused, err := c.Compile(in)
	if err != nil || reused.Reused == 0 || !proto.Equal(before, reused.Messages[0]) || reused.Messages[len(reused.Messages)-1].Id != "next" {
		t.Fatal(err, reused)
	}
	in.History[2] = proto.CloneOf(in.History[2])
	in.History[2].Content = "edited output " + strings.Repeat("B", 3000)
	edited, err := c.Compile(in)
	if err != nil || edited.Digest != compile(t, in).Digest || edited.Messages[0].Version == before.Version || strings.Contains(edited.Messages[0].Content, "old output") || !strings.Contains(edited.Messages[0].Content, "edited output") {
		t.Fatal(err, edited)
	}
	in.History = append(in.History[:1], in.History[3:]...)
	fork, err := c.Compile(in)
	if err != nil || fork.Estimate.ManualCompaction == nil || fork.Estimate.ManualCompaction.MessageCount != 0 || len(fork.Covered) != 0 || fork.Messages[0].Id != "old" {
		t.Fatal(err, fork)
	}
}

func TestManualPreservesPairsPendingAndPinnedInputs(t *testing.T) {
	for _, tc := range []string{"missing", "split", "duplicate", "small", "protected"} {
		t.Run(tc, func(t *testing.T) {
			in := manualInput()
			switch tc {
			case "missing":
				in.Plan.ManualCompactThrough = "hidden"
			case "split":
				in.Plan.ManualCompactThrough = "read"
			case "duplicate":
				in.History[0].Id = "res-read"
			case "small":
				in.History[0].Content = "hi"
				in.Plan.ManualCompactThrough = "old"
			case "protected":
				in.History[2].Content += `{"state":"pending_approval"}`
				in.Anchor = "old"
			}
			out := compile(t, in)
			if out.Estimate.ManualCompaction == nil || out.Estimate.ManualCompaction.MessageCount != 0 || out.Estimate.Input != out.Raw || len(out.Covered) != 0 || len(out.Messages) != len(in.History) {
				t.Fatal(out.Estimate, out.Covered)
			}
		})
	}
	in := manualInput()
	in.Pinned = map[string]bool{"res-read": true}
	out := compile(t, in)
	if !slices.Equal(out.Covered, []string{"old"}) || out.Messages[1].ToolCalls[0].Id != out.Messages[2].ToolCallId {
		t.Fatal(out.Covered)
	}
	in.Plan.ManualCompactThrough = ""
	noManual := compile(t, in)
	if noManual.Estimate.ManualCompaction != nil || noManual.Estimate.Input != out.Raw {
		t.Fatal(noManual.Estimate)
	}
}

func TestManualAndBudgetUseOriginalExchanges(t *testing.T) {
	in := manualInput()
	first := compile(t, in)
	in.Plan.Route.ContextWindow = first.Estimate.Input - 25 + in.Plan.Route.ReservedOutput
	fitted := compile(t, in)
	if fitted.Estimate.Input >= first.Estimate.Input || !proto.Equal(fitted.Estimate.ManualCompaction, first.Estimate.ManualCompaction) || !slices.Equal(fitted.Covered, first.Covered) || strings.Contains(fitted.Messages[0].Content, "summary_") || strings.Count(fitted.Messages[0].Content, "[History:") != 1 {
		t.Fatal(fitted.Estimate, fitted.Covered, fitted.Messages[0])
	}
}
