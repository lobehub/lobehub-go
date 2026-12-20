package worker

import (
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"google.golang.org/protobuf/proto"
)

func TestPreviewIsReadOnlyAndDoesNotExposeSources(t *testing.T) {
	h, s, _ := newPlanHost(t, "preview")
	web := httptest.NewServer(s.Handler())
	defer web.Close()
	client := rpc.NewContextServiceClient(web.Client(), web.URL)
	q := &v1.PreviewRequest{OperationId: "op", Plan: proto.CloneOf(h.plan), HistoryRev: 3, PendingActions: 2, Unknown: []string{"uncommitted_tail"}, Messages: []*v1.ModelMessage{{Role: "user", Content: "secret body", Parts: []*v1.Material{{Kind: "image", AttachmentRef: "secret object"}}}}}
	q.Plan.Route.Capabilities = append(q.Plan.Route.Capabilities, "image")
	if _, err := client.Preview(t.Context(), request(q, "wrong")); err == nil {
		t.Fatal("anonymous preview")
	}
	var first *v1.ContextEstimate
	for i := 0; i < 2; i++ {
		reply, err := client.Preview(t.Context(), request(q, s.cfg.ServiceToken))
		if err != nil {
			t.Fatal(err)
		}
		got := reply.Msg
		if got.OperationId != "op" || got.Generation != 1 || got.HistoryRev != 3 || got.PendingActions != 2 || got.Input == 0 || got.Budget != 7168 || got.Media != 1 || strings.Contains(got.String(), "secret") || !slices.Contains(got.Unknown, "uncommitted_tail") || !slices.Contains(got.Unknown, "media_tokens") {
			t.Fatal(got)
		}
		if first != nil && !proto.Equal(first, got) {
			t.Fatal("preview changed")
		}
		first = got
	}
	q.Plan.Features = append(q.Plan.Features, "visitor.v1")
	if _, err := client.Preview(t.Context(), request(q, s.cfg.ServiceToken)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.acquisitions+h.grants+h.invoked+len(h.input)+len(h.traces)+len(h.submitted) != 0 {
		t.Fatal("preview caused side effects")
	}
}

func TestManualPreviewAcknowledgesOnlyCurrentSelections(t *testing.T) {
	h, s, _ := newPlanHost(t, "manual")
	web := httptest.NewServer(s.Handler())
	defer web.Close()
	client := rpc.NewContextServiceClient(web.Client(), web.URL)
	q := &v1.PreviewRequest{OperationId: "preview", Plan: proto.CloneOf(h.plan), HistoryRev: 4, Messages: []*v1.ModelMessage{
		{Id: "old", Role: "user", Content: strings.Repeat("secret", 800)},
		{Id: "tail", Role: "user", Content: "goal"},
	}}
	if !slices.Contains(features(), "manual_compaction.v1") {
		t.Fatal("missing negotiation")
	}
	for _, id := range []string{"", "deleted", "old"} {
		q.Plan.ManualCompactThrough = id
		r, err := client.Preview(t.Context(), request(q, s.cfg.ServiceToken))
		if err != nil {
			t.Fatal(err)
		}
		m := r.Msg.ManualCompaction
		if (m == nil) != (id == "") || strings.Contains(r.Msg.String(), "secret") || (m.GetMessageCount() == 1) != (id == "old") || id == "old" && (m.AfterTokens != r.Msg.Input || m.AfterTokens >= m.BeforeTokens) {
			t.Fatal(r.Msg)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.acquisitions+h.grants+h.invoked+len(h.input)+len(h.traces)+len(h.submitted) != 0 {
		t.Fatal("manual preview had side effects")
	}
}
