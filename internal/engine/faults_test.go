package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/ledger"
	"github.com/lobehub/lobehub-go/internal/provider"
)

// byHistory answers by how many replies the request holds, not by how often the
// model was asked.
func byHistory(script ...reply) reply {
	return func(ctx context.Context, r *Request) (*provider.Completion, error) {
		if r.Summary {
			return says("they talked")(ctx, r)
		}
		answers := 0
		for _, m := range list(r.Payload.Get("messages")) {
			if one := obj(m); one.Get("role") == "assistant" && len(list(one.Get("tool_calls"))) > 0 {
				answers++
			}
		}
		return script[min(answers, len(script)-1)](ctx, r)
	}
}

func (w *world) steer(id string) {
	w.t.Helper()
	w.signal(id, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{Id: id, Text: id, SentAtMs: 1767323045000, TimeZone: "Asia/Shanghai"}}})
}

func (w *world) stop() {
	w.t.Helper()
	w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
}

// A worker that dies around any change of the database leaves what one that
// lives does, whatever else happens during the turn.
func TestPowerCutsAroundSignals(t *testing.T) {
	type way struct {
		// begin prepares the world and starts the turn, act does the rest.
		begin          func(w *world) *loopv1.StartRequest
		act            func(w *world)
		status, reason string
	}
	ways := map[string]way{
		"steer": {
			begin: func(w *world) *loopv1.StartRequest {
				w.replies = []reply{byHistory(says("", `read {}`), says("done"))}
				var once sync.Once
				w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
					once.Do(func() { w.steer("one"); w.steer("two") })
					return gives("x")(ctx, r, receive)
				}
				return w.request()
			},
			act:    func(*world) {},
			status: "done", reason: "done",
		},
		"another turn": {
			begin: func(w *world) *loopv1.StartRequest {
				w.replies = []reply{byHistory(says("", `write {}`), says("done"))}
				w.tools["write"] = child(`{"threadId":"thd"}`)
				return w.request()
			},
			act: func(w *world) {
				event(w, (*loopv1.TurnEvent).GetParked)
				w.steer("meanwhile")
				w.childSays(`{"status":"completed"}`)
			},
			status: "done", reason: "done",
		},
		"summary": {
			begin:  func(w *world) *loopv1.StartRequest { return w.long(byHistory(says("done"))) },
			act:    func(*world) {},
			status: "done", reason: "done",
		},
		"stop": {
			begin: func(w *world) *loopv1.StartRequest {
				w.replies = []reply{byHistory(says("", `remove {}`, `remove {"path":"b"}`))}
				return w.request()
			},
			act: func(w *world) {
				event(w, (*loopv1.TurnEvent).GetApprovalRequested)
				w.stop()
			},
			status: "interrupted", reason: "interrupted",
		},
	}
	for name, one := range ways {
		scenario := func(t *testing.T, cut int) (string, int) {
			w := newWorld(t)
			w.cut, w.revive = cut, true
			w.start(one.begin(w))
			w.engine()
			one.act(w)
			w.finished(one.status, one.reason)
			last := ""
			if one.status == "done" {
				last = w.sent(len(w.requests) - 1)
			}
			w.mu.Lock()
			changes := w.changes
			w.mu.Unlock()
			return last + "\n" + w.rows(), changes
		}
		t.Run(name, func(t *testing.T) {
			want, changes := scenario(t, 0)
			t.Log(changes, want)
			for cut := 1; cut <= changes; cut++ {
				t.Run(fmt.Sprint(cut), func(t *testing.T) {
					if got, _ := scenario(t, cut); got != want {
						t.Fatalf("got  %s\nwant %s", got, want)
					}
				})
			}
		})
	}
}

// Messages do not wake a turn that waits. They join once a call has run. When
// the model goes on with nothing but an answer from outside, they join after
// what it does next, as they always have.
func TestMessagesWaitWithTheTurn(t *testing.T) {
	const asked = "system: Be brief.\nuser: hi\nassistant:  +1\ntool: "
	for name, one := range map[string]struct {
		call   string
		goOn   func(w *world)
		result string
		joins  bool
	}{
		"approve":         {"remove {}", func(w *world) { w.approve("approve") }, "removed", true},
		"reject_continue": {"remove {}", func(w *world) { w.approve("reject_continue") }, "User reject this tool calling without reason", false},
		"held call":       {"write {}", func(w *world) { w.childSays(`{"status":"completed"}`) }, "child says", true},
		"another turn":    {"write {}", func(w *world) { w.childSays(`{"status":"completed"}`) }, "child says", false},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("", one.call), says("", `read {}`), says("done")}
			w.tools["remove"], w.tools["read"], w.tools["write"] = gives("removed"), gives("x"), child(`{"threadId":"thd"}`)
			if name == "held call" {
				w.tools["write"] = func(_ context.Context, _ *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
					return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{Reason: "input", RequestJson: `{"held":true}`}}})
				}
			}
			w.start(w.request())
			w.engine()
			w.until("a waiting turn", func() bool { return len(w.shown) > 0 && w.shown[len(w.shown)-1].Kind == "left" })
			w.steer("meanwhile")
			time.Sleep(300 * time.Millisecond)
			w.mu.Lock()
			w.equal(len(w.requests), 1)
			w.mu.Unlock()
			one.goOn(w)
			w.finished("done", "done")
			next, last := asked+one.result, "\nassistant:  +1\ntool: x"
			if one.joins {
				next += "\nuser: meanwhile"
			} else {
				last += "\nuser: meanwhile"
			}
			w.equal(w.sent(1), next)
			w.equal(w.sent(2), next+last)
		})
	}
}

// Someone who lost access while the turn ran adds nothing to it.
func TestAMessageWithoutRightsStaysOut(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("never")}
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		w.steer("late")
		w.mu.Lock()
		w.denied = "not a member"
		w.mu.Unlock()
		return gives("x")(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	w.finished("error", "error")
	w.equal(len(w.requests), 1)
	w.is(`1`, `SELECT count(*) FROM messages WHERE role = 'user'`)
}

// An approval and a stop that arrive together leave one decision, and the call
// runs at most once.
func TestApprovalAgainstStop(t *testing.T) {
	for i := range 24 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{byHistory(says("", `remove {}`), says("done"))}
			w.tools["remove"] = gives("removed")
			// Some of the workers die around the decision.
			if w.revive = true; i%3 == 0 {
				w.cut = 5 + i/3
			}
			w.start(w.request())
			w.engine()
			card := event(w, (*loopv1.TurnEvent).GetApprovalRequested).GetToolMessageIds()[0]
			var both sync.WaitGroup
			for _, one := range []*loopv1.SignalRequest{
				{SignalId: "yes", Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{Kind: "approve", ToolMessageId: card, ResolutionId: "r1"}}},
				{SignalId: "stop", Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}},
			} {
				both.Go(func() {
					if status := w.try(one); status != ledger.Accepted && one.GetStop() != nil {
						// Nobody is left to stop.
						w.until("the end", func() bool {
							return slices.ContainsFunc(w.events, func(e *loopv1.TurnEvent) bool { return e.GetFinished() != nil })
						})
					}
				})
			}
			both.Wait()
			end := event(w, (*loopv1.TurnEvent).GetFinished)
			w.mu.Lock()
			calls := map[string]bool{}
			for _, call := range w.calls {
				calls[call.GetDispatchId()] = true
			}
			w.mu.Unlock()
			state := w.read(`SELECT jsonb_build_object('s', p.intervention ->> 'status', 'c', m.content) FROM messages m JOIN message_plugins p USING (id)`)
			t.Log(end.GetReason(), len(calls), state)
			switch {
			case len(calls) > 1:
				t.Fatal("the call ran again")
			case end.GetStatus() == "done" && (len(calls) != 1 || !strings.Contains(state, "removed") || !strings.Contains(state, "approved")):
				t.Fatal("the turn went on without the call")
			case end.GetStatus() != "done" && end.GetStatus() != "interrupted":
				t.Fatal(end)
			case strings.Contains(state, "pending"):
				t.Fatal("the card still asks")
			case len(calls) == 0 && !strings.Contains(state, "aborted"):
				t.Fatal("a call that did not run looks approved")
			}
		})
	}
}

// The model reads that a tool does not exist and goes on.
func TestAToolThatDoesNotExist(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("let me see", `fetch {}`), says("done")}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.calls), 0)
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant: let me see +1\ntool: Tool call rejected: no available tool is named files____fetch____builtin. Copy a name exactly as declared in the tools schema and call it again.")
}

// The third reply in a row that names none ends the turn and says so.
func TestToolsThatKeepNotExisting(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("let me see", `fetch {}`)}
	w.start(w.request())
	w.engine()
	w.finished("done", "tool_name_unresolved")
	w.equal(len(w.requests), 3)
	w.is(`["let me see","let me see","let me see\n\nStopped after 3 consecutive replies called tools that do not exist."]`,
		`SELECT jsonb_agg(content ORDER BY created_at, id) FROM messages WHERE role = 'assistant'`)
}

// A call without an argument its tool requires is made all the same.
func TestArgumentsThatAreMissing(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("done")}
	w.tools["read"] = gives("needs a path")
	r := w.request()
	r.Toolset.Tools[0].ManifestJson = strings.Replace(r.Toolset.Tools[0].ManifestJson, `"parameters":{"type":"object"`, `"parameters":{"required":["path"],"type":"object"`, 1)
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.calls), 1)
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +1\ntool: needs a path")
}
