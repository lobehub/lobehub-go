package worker

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// A fork can end at a tool-calling assistant or part way through its results.
// Subsequent sends must neither re-execute missing calls nor invent success.
func TestForkedToolHistory(t *testing.T) {
	for _, tc := range []struct {
		name        string
		firstResult bool
	}{
		{"assistant boundary", false}, {"partial tool boundary", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, svc, wake := newPlanHost(t, "branch")
			history := []*v1.ModelMessage{
				{Role: "user", Id: "before", Content: "before"},
				{Role: "assistant", Id: "calls", ParentId: "before", ToolCalls: []*v1.ToolCall{
					{Id: "one", Name: "lookup", ArgumentsJson: "{}"}, {Id: "two", Name: "lookup", ArgumentsJson: "{}"},
				}},
			}
			if tc.firstResult {
				history = append(history, &v1.ModelMessage{Role: "tool", Id: "known", ParentId: "calls", ToolCallId: "one", Name: "lookup", Content: "confirmed"})
			}
			h.mu.Lock()
			h.history = history
			preview := &v1.PreviewRequest{OperationId: "preview", Plan: proto.CloneOf(h.plan), Messages: append(history[:len(history):len(history)], &v1.ModelMessage{Role: "user", Id: "u", Content: "task"})}
			h.mu.Unlock()
			original := proto.CloneOf(preview)
			estimate, err := svc.Preview(t.Context(), connect.NewRequest(preview))
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(preview, original) {
				t.Fatal("preview rewrote the persisted history")
			}
			wake(1)
			await(t, h.done)
			h.awaitDiagnostics(t)
			h.mu.Lock()
			defer h.mu.Unlock()
			if len(h.input) != 1 || h.grants != 0 || h.invoked != 0 || h.action != nil {
				t.Fatal("fork dispatched a historical action or retried a model call")
			}
			var step struct {
				Loop struct {
					Transformations []struct{ Source, Kind, Reason string }
				}
			}
			if len(h.traces) != 1 || json.Unmarshal(h.traces[0].Payload, &step) != nil {
				t.Fatal("missing model diagnostics")
			}
			missing := 0
			for _, change := range step.Loop.Transformations {
				if change.Source == "calls" && change.Kind == "converted" && change.Reason == "missing_result" {
					missing++
				}
			}
			wantMissing := 2
			if tc.firstResult {
				wantMissing = 1
			}
			if missing != wantMissing {
				t.Fatal("incorrect missing-result count in trace", missing)
			}
			sent := h.input[0].Messages
			if len(sent) != 5 || sent[4].Id != "u" || len(sent[1].ToolCalls) != 2 {
				t.Fatalf("unpaired model history: %v", sent)
			}
			for i, m := range sent[2:4] {
				if m.Role != "tool" || sent[1].ToolCalls[i].Id != m.ToolCallId {
					t.Fatal("unpaired result", i)
				}
				if tc.firstResult && i == 0 {
					if m.Content != "confirmed" {
						t.Fatal("lost existing evidence")
					}
					continue
				}
				var status struct{ Status, Execution string }
				if json.Unmarshal([]byte(m.Content), &status) != nil || status.Status != "interrupted" || status.Execution != "unknown" {
					t.Fatal("fabricated a missing result")
				}
			}
			withPairs := proto.CloneOf(preview)
			withPairs.Messages = sent
			paired, err := svc.Preview(t.Context(), connect.NewRequest(withPairs))
			if err != nil || paired.Msg.Input != estimate.Msg.Input {
				t.Fatal("preview counted a different projection", err)
			}
		})
	}
}

func TestPreviewKeepsSurroundingContextForBlockedHistory(t *testing.T) {
	h, svc, _ := newPlanHost(t, "branch")
	blocked := &v1.ModelMessage{Role: "user", Id: "file", Parts: []*v1.Material{{Kind: "image", Required: true, AttachmentRef: "private-image", Provider: "elsewhere", RouteRef: "elsewhere"}}}
	preview := &v1.PreviewRequest{OperationId: "preview", Plan: proto.CloneOf(h.plan), Messages: []*v1.ModelMessage{blocked}}
	count := func() uint64 {
		reply, err := svc.Preview(t.Context(), connect.NewRequest(preview))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(reply.Msg.Unknown, "required_material") || strings.Contains(reply.Msg.String(), "private-image") {
			t.Fatal("preview lost the material boundary")
		}
		return uint64(reply.Msg.Input)
	}
	base := count()
	preview.Messages = append(preview.Messages, &v1.ModelMessage{Role: "user", Id: "next", Content: strings.Repeat("context ", 80)})
	if count() <= base {
		t.Fatal("unavailable attachment hid the rest of the context")
	}
}
