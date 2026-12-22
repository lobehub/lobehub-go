package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/execution"
)

// Fail one frame with the socket still live, or drop the response altogether.
// The next publisher must replay the immutable prefix including its timestamps.
func TestTerminalProjectionsRequireAcknowledgement(t *testing.T) {
	for _, scope := range []string{"workspace", "visitor", "owner"} {
		for _, mode := range []string{"reject", "disconnect"} {
			t.Run(scope+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				var opened atomic.Int32
				frames := make(chan [][]byte, 2)
				limit := 3
				if scope == "workspace" {
					limit = 5
				}
				failure := limit - 1
				if mode == "reject" {
					failure = 1
				}
				gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, err := websocket.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer conn.CloseNow()
					first := opened.Add(1) == 1
					var got [][]byte
					defer func() { frames <- got }()
					for {
						_, raw, err := conn.Read(ctx)
						if err != nil {
							return
						}
						var f struct {
							Type    string
							EventID string
						}
						if json.Unmarshal(raw, &f) != nil {
							return
						}
						reply := "ack"
						if f.Type != "open" {
							got = append(got, raw)
							if first && len(got) == failure {
								if mode == "disconnect" {
									return
								}
								reply = "reject"
							}
						}
						if wsjson.Write(ctx, conn, map[string]any{"type": reply, "eventId": f.EventID}) != nil || f.Type == "end" {
							return
						}
					}
				}))
				defer gateway.Close()
				s := &Service{cfg: Config{GatewayURL: gateway.URL, GatewayToken: "test"}}
				j := &job{Turn: "turn", Operation: "turn", Phase: notifying, Generation: 1, Epoch: 2, ClaimID: "claim", User: "user", Topic: "topic", Revision: 7, FinalRevision: 8, FinalID: "final", EventTime: 123456, Reason: "done"}
				if scope == "workspace" {
					j.Workspace = "space"
				} else if scope == "visitor" {
					j.Scope = "visitor"
					j.Viewer = "visitor"
				}
				run := func(failing bool) [][]byte {
					err := s.executePlan(ctx, j, nil)
					if (err != nil) != failing {
						t.Fatal("wrong terminal outcome", err)
					}
					select {
					case list := <-frames:
						return list
					case <-ctx.Done():
						t.Fatal("publisher did not stop")
						return nil
					}
				}
				first, second := run(true), run(false)
				if len(first) != failure || len(second) != limit || !bytes.Contains(second[limit-1], []byte(`"type":"end"`)) {
					t.Fatal("sent beyond unacknowledged publication", len(first), len(second))
				}
				for i, data := range first {
					if !bytes.Equal(data, second[i]) {
						t.Fatal("replay changed projected bytes", i)
					}
				}
				if j.ViewSeq != 0 || j.PublicSeq != 0 || j.Phase != notifying {
					t.Fatal("modified recovery base")
				}
			})
		}
	}
}

func TestDuplicateReceiptRearmsOnlyUnconsumedWake(t *testing.T) {
	ctx := t.Context()
	old, other := sharedFixture(t)
	id := old.j.Turn
	park := func(tr *turn) {
		if err := tr.park([]string{"other"}, time.Now().Add(time.Hour).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		tr.j.Phase = parked
		if err := tr.store.remove(tr.j, ""); err != nil {
			t.Fatal(err)
		}
	}
	park(old)
	p := &v1.Proposal{ActionId: "a", OwnerTurn: id, OriginTurn: id, DispatchId: "dispatch", Call: &v1.ToolCall{Id: "c", Name: "read"}}
	r := &v1.Receipt{ActionId: "a", DispatchId: p.DispatchId, ReceiptId: "receipt", Status: "completed", ResultJson: `{"content":"ok"}`}
	r.ResultDigest = sum([]byte(r.ResultJson))
	cmd := &v1.Command{CommandId: "result", Kind: "receipt", Action: &v1.Action{Proposal: p, Status: "completed", Version: 3, Receipt: r}}
	if reply := appendInbox(t, old.Service, cmd); reply.Duplicate || reply.AcceptedSeq != 2 {
		t.Fatal("not accepted")
	}
	keys := old.store.keys(id)
	if err := old.store.db.ZRem(ctx, keys[1], id).Err(); err != nil {
		t.Fatal(err)
	}
	cmd.CommandId = "retry"
	if reply := appendInbox(t, other.Service, cmd); !reply.Duplicate || reply.AcceptedSeq != 2 {
		t.Fatal("lost original command")
	}
	if err := reloadOwner(t, other); err != nil {
		t.Fatal("duplicate did not restore the pending wake", err)
	}
	other.j.Seen = 2
	park(other)
	if reply := appendInbox(t, old.Service, cmd); !reply.Duplicate || reply.AcceptedSeq != 2 {
		t.Fatal("cursor advanced twice")
	}
	if j, err := old.store.next(nil); err != nil || j != nil {
		t.Fatal("duplicate reopened a different wait", err)
	}
	h, err := other.store.inspect(ctx, &v1.InspectRequest{TurnId: id, CommandId: "retry"})
	if err != nil || !h.Duplicate || h.StopRequested || h.SeenSeq != 2 || h.AcceptedSeq != 2 || h.Commands[0].CommandId != "result" {
		t.Fatal("invalid recovered state", err)
	}
}

func TestRetireFencesRepeatedTakeoverAndDelayedDrafts(t *testing.T) {
	ctx := t.Context()
	initial, _ := sharedFixture(t)
	s := initial.Service
	tr := initial
	id := tr.j.Turn
	db := tr.store.db
	host := execution.Store{DB: db, Deployment: tr.cfg.DeploymentID}
	draft := func(owner *turn, n int) draftUpdate {
		owner.j.Attempt = fmt.Sprint("attempt-", n)
		owner.j.AttemptDigest = owner.j.Attempt
		if err := owner.checkpoint(dispatched); err != nil {
			t.Fatal(err)
		}
		var progress draftProgress
		progress.stage(owner, &v1.RunRecord{IterationNo: 1, AttemptId: owner.j.Attempt, Response: &v1.ModelMessage{}}, "visible")
		item := <-owner.shared.drafts
		if err := owner.shared.saveDraft(ctx, item); err != nil {
			t.Fatal(err)
		}
		return item
	}
	first := draft(initial, 1)
	// Repeated process death before the importing owner's first checkpoint
	// must neither lose the prefix nor make the paid dispatch replayable.
	for n := 2; n <= 4; n++ {
		current := &turn{Service: testScheduler(t, s.cfg)}
		importTurn(t, current)
		if current.partial == nil || current.partial.Response.Content != "visible" || current.state.NextIntent != "interrupted" || current.j.Epoch != uint64(n) {
			t.Fatal("lost draft during repeated takeover", n)
		}
		tr = current
	}
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if db.Exists(ctx, first.keys[1]).Val() != 0 {
		t.Fatal("recovered draft still present")
	}
	deferred := draft(tr, 4)
	initial.retire(initial.j.Epoch)
	if err := initial.shared.saveDraft(ctx, <-initial.shared.drafts); err != nil || db.Exists(ctx, deferred.keys[1]).Val() != 1 {
		t.Fatal("old cleanup removed a new draft", err)
	}
	retire := func(epoch uint64, deleted bool) error {
		_, err := host.Retire(ctx, connect.NewRequest(&v1.RetireExecution{TurnId: id, ThroughEpoch: epoch, Deleted: deleted}))
		return err
	}
	if retire(1, true) == nil || retire(tr.j.Epoch, false) == nil {
		t.Fatal("unconfirmed deletion retired active execution")
	}
	if err := retire(tr.j.Epoch, true); err != nil {
		t.Fatal(err)
	}
	if err := tr.shared.saveDraft(ctx, deferred); err != nil {
		t.Fatal(err)
	}
	if err := tr.store.update(tr.j, 0); !errors.Is(err, errSuperseded) {
		t.Fatal("deleted checkpoint was restored", err)
	}
	if err := tr.readCommands(ctx); !errors.Is(err, errSuperseded) {
		t.Fatal("lost operation remained live", err)
	}
	if err := tr.store.remove(tr.j, ""); !errors.Is(err, errSuperseded) {
		t.Fatal("late finish accepted", err)
	}
	k := tr.store.keys(id)
	if db.Exists(ctx, k[0], k[2], k[3], deferred.keys[1]).Val() != 0 || db.HExists(ctx, k[5], id).Val() || db.ZCard(ctx, k[1]).Val()+db.ZCard(ctx, k[4]).Val() != 0 {
		t.Fatal("retired private data or pending tasks remain")
	}
	if got, err := s.store.inspect(ctx, &v1.InspectRequest{TurnId: id}); err != nil || got.Found {
		t.Fatal("deleted turn visible", err)
	}
}

func TestTerminalWithoutTopicUsesTurnIdentity(t *testing.T) {
	_, cfg, _ := fixture(t)
	svc := &Service{cfg: cfg}
	j := &job{Turn: "op1", Operation: "op1", Phase: notifying, Generation: 1, Epoch: 1, ClaimID: "claim", User: "owner", Revision: 1, FinalRevision: 2, FinalID: "terminal", EventTime: 12, Reason: "done"}
	for range 2 {
		if err := svc.executePlan(t.Context(), j, nil); err != nil {
			t.Fatal("topic-less terminal rejected", err)
		}
	}
}
