package worker

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestSuccessorHintsSurviveTerminalRetryAndStayOwnerOnly(t *testing.T) {
	tr := localJournal(t)
	if init := tr.j.registration(); init.OriginActionID != "" || init.HistoryRev != 0 {
		t.Fatal("normal operations should omit both hint fields")
	}
	tr.input.OriginActionId = proto.String("approved-a")
	if err := tr.restore(); err != nil {
		t.Fatal(err)
	}
	tr.j.Topic = "topic"
	if err := tr.checkpoint(committing); err != nil {
		t.Fatal(err)
	}
	base := tr.j.registration()
	if base.OriginActionID != "approved-a" || base.HistoryRev == 0 || base.HistoryRev != tr.j.Revision {
		t.Fatal("missing initial approval metadata")
	}
	recovered := reopenLocal(t, tr)
	recovered.j.FinalRevision = base.HistoryRev + 1
	recovered.j.Phase = notifying
	if recovered.j.registration() != base {
		t.Fatal("terminal retry changed the approval origin")
	}
	recovered.j.Scope = "visitor"
	recovered.j.Viewer = "visitor-id"
	if init := recovered.j.registration(); init.OriginActionID != "" || init.HistoryRev != 0 || init.TopicID != "" || init.UserID != "visitor-id" {
		t.Fatal("a visitor received owner metadata")
	}
}

func TestRetryRetainsPublishedCursorsWithoutANewCheckpoint(t *testing.T) {
	tr := localJournal(t)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	tr.j.ViewSeq, tr.j.PublicSeq = 4, 2
	tr.j.Retries++
	if err := tr.store.update(tr.j, 0); err != nil {
		t.Fatal(err)
	}
	cold := reopenLocal(t, tr)
	if cold.j.ViewSeq != 4 || cold.j.PublicSeq != 2 {
		t.Fatal("retry restored stale local cursors")
	}
}

func TestCrashBeforeViewCheckpointAndLostTerminalAck(t *testing.T) {
	for _, scope := range []string{"owner", "workspace", "visitor"} {
		t.Run(scope, func(t *testing.T) {
			_, cfg, _ := fixture(t)
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			s := &Service{cfg: cfg}
			initial := job{Turn: "op", Operation: "op", User: "owner", Agent: "agent", Topic: "topic", Generation: 1, ClaimID: "claim", Epoch: 1, Revision: 1, Phase: running, Assistant: "assistant"}
			wantOwner, wantPublic := uint64(1), uint64(0)
			if scope != "owner" {
				initial.Workspace = "workspace"
				wantPublic = 1
			}
			if scope == "visitor" {
				initial.Scope = "visitor"
				initial.Viewer = "viewer"
				wantOwner = 0
			}
			open := func(j *job) *turn {
				tr := &turn{j: j, Service: s, view: s.newView(j)}
				tr.pub = tr.connect(ctx)
				if !tr.pub.online() {
					t.Fatal("gateway unavailable")
				}
				return tr
			}
			// Lose all in-memory progress after the gateway received the frame.
			first := initial
			tr := open(&first)
			tr.view.status(ctx, tr.pub, tr.j, "running")
			tr.pub.close()
			recovered := initial
			active := open(&recovered)
			active.resumeViews()
			if recovered.ViewSeq != wantOwner || recovered.PublicSeq != wantPublic {
				t.Fatal("wrong cursor after crash", recovered.ViewSeq, recovered.PublicSeq)
			}
			active.view.status(ctx, active.pub, active.j, "running")
			if scope != "visitor" {
				active.view.action(ctx, active.pub, active.j, &v1.Action{Proposal: &v1.Proposal{Call: &v1.ToolCall{Id: "call", Name: "read"}, ActionId: "action"}, Version: 1, Status: "pending"})
			}
			recovered.Phase = notifying
			recovered.FinalRevision = 2
			recovered.EventTime = 12345678
			recovered.FinalID = "done"
			recovered.Reason = "done"
			baseOwner, basePublic := recovered.ViewSeq, recovered.PublicSeq
			if err := active.notifyEnd(ctx); err != nil {
				t.Fatal("first notification", err)
			}
			active.pub.close()
			if recovered.ViewSeq != baseOwner || recovered.PublicSeq != basePublic {
				t.Fatal("terminal send mutated durable replay base")
			}
			// Simulate a lost final response. Even a completed operation accepts an
			// exact replay, but would reject any new timestamp, ID or payload.
			retry := &turn{j: &recovered, Service: s}
			if err := retry.notifyEnd(ctx); err != nil {
				t.Fatal("lost terminal acknowledgement", err)
			}
			retry.pub.close()
		})
	}
}
