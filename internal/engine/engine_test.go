package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/ledger"
	"github.com/lobehub/lobehub-go/internal/provider"
	"github.com/lobehub/lobehub-go/internal/rules"
	"github.com/lobehub/lobehub-go/internal/store"
	"github.com/lobehub/lobehub-go/internal/testdb"
	"github.com/lobehub/lobehub-go/internal/testredis"
)

// world is a LobeHub with real stores around the engine, and a scripted model
// and host.
type world struct {
	t     *testing.T
	redis *redis.Client
	sql   *pgxpool.Pool
	// worker may do less in the database.
	worker  *pgxpool.Pool
	dep     string
	engines atomic.Int32

	mu sync.Mutex
	// replies answer the model requests in order, the last one again and again.
	replies  []reply
	requests []*Request
	// tools run the calls by API name.
	tools map[string]tool
	calls []*loopv1.ExecuteToolRequest
	// events are what the host confirmed.
	events []*loopv1.TurnEvent
	shown  []Update
	// pieces arrive before each reply.
	pieces []provider.Event
	// look is asked while something is shown.
	look      func(Update)
	settled   []*loopv1.TurnEvent
	refuses   func(*loopv1.TurnEvent) error
	unsettled error

	// cut ends the worker before or after its nth change of the database.
	cut     int
	changes int
	power   func()
	// revive starts another worker after the cut.
	revive bool

	denied    string
	revoked   []string
	images    []string
	refreshed []object
	noFiles   bool
	snapshots map[string]object

	recorder Recorder
	traced   func() bool
}

type (
	reply func(ctx context.Context, r *Request) (*provider.Completion, error)
	tool  func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error
)

func newWorld(t *testing.T) *world {
	t.Helper()
	t.Parallel()
	w := &world{t: t, dep: "engine-" + strings.ToLower(rand.Text()), tools: map[string]tool{}, snapshots: map[string]object{}}
	var err error
	w.redis, err = durable.Open(testredis.URL(t), w.dep, 32)
	w.ok(err)
	var address string
	w.sql, address = testdb.Open(t)
	w.worker = testdb.Connect(t, address)
	t.Cleanup(func() {
		ctx := context.Background()
		for i := range durable.Partitions {
			if keys, _ := w.redis.Keys(ctx, durable.Prefix(w.dep, i)+"*").Result(); len(keys) > 0 {
				w.redis.Del(ctx, keys...)
			}
		}
		_ = w.redis.Close()
	})
	w.exec(`INSERT INTO users (id) VALUES ('u')`)
	w.exec(`INSERT INTO topics (id, user_id, status, metadata) VALUES ('tpc', 'u', 'running',
		'{"runningOperation":{"operationId":"op"},"loopBranch":{"id":"b","activeTurnId":"op","generation":1,"historyRev":4,"tailMessageId":"q"}}')`)
	w.exec(`INSERT INTO messages (id, role, content, user_id, topic_id) VALUES ('q', 'user', 'hi', 'u', 'tpc'), ('a1', 'assistant', '...', 'u', 'tpc')`)
	w.exec(`INSERT INTO agent_operations (id, user_id, topic_id, status, started_at, metadata) VALUES ('op', 'u', 'tpc', 'running', now(), '{"loop":{"generation":1}}')`)
	return w
}

func (w *world) ok(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) exec(sql string, args ...any) {
	w.t.Helper()
	_, err := w.sql.Exec(context.Background(), sql, args...)
	w.ok(err)
}

// read returns one value as JSON.
func (w *world) read(sql string, args ...any) string {
	w.t.Helper()
	var out *string
	w.ok(w.sql.QueryRow(context.Background(), "SELECT to_jsonb(("+sql+"))::text", args...).Scan(&out))
	if out == nil {
		return "null"
	}
	return *out
}

func (w *world) is(want, sql string, args ...any) {
	w.t.Helper()
	var a, b any
	got := w.read(sql, args...)
	w.ok(json.Unmarshal([]byte(got), &a))
	w.ok(json.Unmarshal([]byte(want), &b))
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	if string(x) != string(y) {
		w.t.Fatalf("%s\ngot  %s\nwant %s", sql, x, y)
	}
}

func (w *world) Call(ctx context.Context, r *Request, receive func(provider.Event) error) (*provider.Completion, error) {
	for _, piece := range w.pieces {
		if err := receive(piece); err != nil {
			return nil, err
		}
	}
	w.mu.Lock()
	next := w.replies[min(len(w.requests), len(w.replies)-1)]
	w.requests = append(w.requests, r)
	w.mu.Unlock()
	if r.Sent != nil {
		r.Sent(js.Stringify(r.Payload))
	}
	return next(ctx, r)
}

func (w *world) ExecuteTool(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
	if r.GetIdentifier() == InternalTool {
		return w.internal(r, receive)
	}
	w.mu.Lock()
	w.calls = append(w.calls, r)
	run := w.tools[r.GetApiName()]
	w.mu.Unlock()
	if run == nil {
		return connect.NewError(connect.CodeNotFound, errors.New("no tool "+r.GetApiName()))
	}
	return run(ctx, r, receive)
}

// internal is what the host does for the engine itself.
func (w *world) internal(r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	arguments, state := must(js.Parse(r.GetArgumentsJson())).(object), object(nil)
	switch r.GetApiName() {
	case "check_context_sources":
		out := []any{}
		for _, id := range list(arguments.Get("ids")) {
			if slices.Contains(w.revoked, str(id)) {
				out = append(out, id)
			}
		}
		state = js.Obj("revoked", out)
	case "refresh_materials":
		w.refreshed = append(w.refreshed, arguments)
		state = js.Obj("materialsPatch", js.Obj("toolRun", "merged"))
	case "save_generated_image":
		if w.noFiles {
			return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{Content: "no storage"}}})
		}
		w.images = append(w.images, str(arguments.Get("mimeType"))+" "+str(arguments.Get("data")))
		state = js.Obj("fileId", "f", "url", "https://files/"+str(arguments.Get("data")))
	}
	return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{Success: true, StateJson: string(js.Stringify(state))}}})
}

func (w *world) OnTurnEvent(_ context.Context, event *loopv1.TurnEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refuses != nil {
		if err := w.refuses(event); err != nil {
			return err
		}
	}
	// An event can arrive again under its ID.
	if !slices.ContainsFunc(w.events, func(e *loopv1.TurnEvent) bool { return e.GetEventId() == event.GetEventId() }) {
		w.events = append(w.events, event)
	}
	return nil
}

func (w *world) Allowed(context.Context, *loopv1.StartRequest) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.denied, nil
}

func (w *world) Load(_ context.Context, _ string, ids []string) (map[string]object, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]object{}
	for _, id := range ids {
		if one := w.snapshots[id]; one != nil {
			out[id] = one
		}
	}
	return out, nil
}

func (w *world) Commit(_ context.Context, _, id string, snapshot object) (object, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.snapshots[id] == nil {
		w.snapshots[id] = snapshot
	}
	return w.snapshots[id], nil
}

func (w *world) Show(_ string, u Update) {
	if w.look != nil {
		w.look(u)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.shown = append(w.shown, u)
}

func (w *world) Settle(_ context.Context, ended *loopv1.TurnEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.settled = append(w.settled, ended)
	return w.unsettled
}

func (w *world) ledger(release string) *ledger.Ledger {
	return ledger.New(w.redis, ledger.Config{Deployment: w.dep, Worker: fmt.Sprintf("w%d", w.engines.Add(1)), Release: release})
}

type testLog struct{ t *testing.T }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

// frail is a store whose worker can lose its power around a change.
type frail struct {
	Store
	w *world
}

func (f *frail) around(ctx context.Context, change func() error) error {
	hit := func() bool {
		f.w.mu.Lock()
		defer f.w.mu.Unlock()
		f.w.changes++
		if f.w.changes == f.w.cut {
			f.w.power()
			if f.w.revive {
				go f.w.engine()
			}
			return true
		}
		return false
	}
	if hit() {
		return ctx.Err()
	}
	err := change()
	if err == nil && hit() {
		return ctx.Err()
	}
	return err
}

func (f *frail) SaveAnswer(ctx context.Context, t store.Turn, a store.Answer, p *store.Progress, r []store.NewTool) error {
	return f.around(ctx, func() error { return f.Store.SaveAnswer(ctx, t, a, p, r) })
}

func (f *frail) OpenAnswer(ctx context.Context, t store.Turn, a store.NewAnswer) error {
	return f.around(ctx, func() error { return f.Store.OpenAnswer(ctx, t, a) })
}

func (f *frail) OpenTools(ctx context.Context, t store.Turn, parent string, tools []store.NewTool) error {
	return f.around(ctx, func() error { return f.Store.OpenTools(ctx, t, parent, tools) })
}

func (f *frail) FinishTool(ctx context.Context, t store.Turn, r store.ToolOutcome, p store.Progress, next *store.NewAnswer) error {
	return f.around(ctx, func() error { return f.Store.FinishTool(ctx, t, r, p, next) })
}

func (f *frail) Decide(ctx context.Context, t store.Turn, d store.Decision) error {
	return f.around(ctx, func() error { return f.Store.Decide(ctx, t, d) })
}

func (f *frail) Park(ctx context.Context, t store.Turn, status string, at time.Time, totals store.Totals) error {
	return f.around(ctx, func() error { return f.Store.Park(ctx, t, status, at, totals) })
}

func (f *frail) Finish(ctx context.Context, t store.Turn, end store.End) error {
	return f.around(ctx, func() error { return f.Store.Finish(ctx, t, end) })
}

func (f *frail) OpenGroup(ctx context.Context, t store.Turn, g store.Group) error {
	return f.around(ctx, func() error { return f.Store.OpenGroup(ctx, t, g) })
}

func (f *frail) FinishGroup(ctx context.Context, t store.Turn, id, summary string, sources []string) error {
	return f.around(ctx, func() error { return f.Store.FinishGroup(ctx, t, id, summary, sources) })
}

// engine starts a worker. leave drains it, kill ends it like a power cut.
func (w *world) engine() (leave, kill func()) {
	e := New(w.ledger(""), Config{
		Slots: 4, Store: &frail{store.New(w.worker), w}, Host: w, Device: w, Models: w, Access: w, Snapshots: w, Viewer: w, Recorder: w.recorder,
		Names: rules.ToolNames{MaxLength: 64}, Mark: func() string { return "mark" },
		Log: slog.New(slog.NewTextHandler(testLog{w.t}, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w.mu.Lock()
	w.power = cancel
	w.mu.Unlock()
	go func() {
		e.Run(ctx)
		close(done)
	}()
	w.t.Cleanup(func() { cancel(); <-done })
	return func() { e.Drain(); <-done }, func() { cancel(); <-done }
}

const manifests = `[
	{"identifier":"files","meta":{"title":"Files"},"type":"builtin","api":[
		{"name":"read","description":"Reads","readOnly":true,"parameters":{"type":"object","properties":{"path":{"type":"string"}}}},
		{"name":"write","description":"Writes","parameters":{"type":"object","properties":{"path":{"type":"string"}}}},
		{"name":"remove","description":"Removes","humanIntervention":"required","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}]}]`

func (w *world) request() *loopv1.StartRequest {
	var all []json.RawMessage
	w.ok(json.Unmarshal([]byte(manifests), &all))
	definitions := []any{}
	for _, name := range []string{"read", "write", "remove"} {
		definitions = append(definitions, js.Obj("function", js.Obj("description", name, "name", "files____"+name+"____builtin", "parameters", js.Obj("type", "object", "properties", js.Obj())), "type", "function"))
	}
	return &loopv1.StartRequest{
		TurnId: "op", UserMessageId: "q", AssistantMessageId: "a1",
		Scope: &loopv1.TurnScope{UserId: "u", AgentId: "agt", TopicId: "tpc", BranchId: "b", HistoryRev: 4, Generation: 1},
		Context: &loopv1.TurnContext{MaterialsJson: `{"input":{"systemRole":"Be brief.","messages":[{"id":"q","role":"user","content":"hi","createdAt":1767323045000,"updatedAt":1767323045000}]},
			"model":{"agent":{"chatConfig":{}},"facts":{"cards":[{"id":"m","providerId":"p","abilities":{"functionCall":true}}]}}}`},
		Toolset: &loopv1.Toolset{
			Tools:           []*loopv1.Tool{{Identifier: "files", ManifestJson: string(all[0]), Source: "builtin", Executor: "server"}},
			DefinitionsJson: string(js.Stringify(definitions)), EnabledIds: []string{"files"},
		},
		Approval: &loopv1.Approval{Mode: "manual"},
		Route:    &loopv1.ModelRoute{Provider: "p", Model: "m", CardJson: `{"id":"m","providerId":"p","contextWindowTokens":100000}`},
	}
}

func (w *world) start(r *loopv1.StartRequest) {
	w.t.Helper()
	if w.recorder != nil {
		r.Trace = &loopv1.TracePolicy{Record: true, Prefix: "agent-traces/v1/" + strings.Repeat("0", 64) + "/" + digestOf(r.GetTurnId()) + "/"}
	}
	body, err := proto.Marshal(r)
	w.ok(err)
	_, err = w.ledger("").Start(context.Background(), r.GetTurnId(), "tpc", "u", r.GetToolset().GetCatalogHash(), body)
	w.ok(err)
}

func (w *world) signal(id string, s *loopv1.SignalRequest) {
	w.t.Helper()
	s.SignalId = id
	if status := w.try(s); status != ledger.Accepted {
		w.t.Fatalf("signal %s: %v", id, status)
	}
}

// try sends a signal that the turn may not want any more.
func (w *world) try(s *loopv1.SignalRequest) ledger.Status {
	w.t.Helper()
	s.TurnId, s.SentAtMs = "op", time.Now().UnixMilli()
	body, err := proto.Marshal(s)
	w.ok(err)
	kind := ledger.Signal{Turn: "op", ID: s.GetSignalId(), Body: body, Subject: s.GetSignalId()}
	switch k := s.GetKind().(type) {
	case *loopv1.SignalRequest_Stop:
		kind.Kind = ledger.Stop
	case *loopv1.SignalRequest_SwitchModel:
		kind.Kind = ledger.Switch
	case *loopv1.SignalRequest_Steer:
		kind.Kind, kind.Subject = ledger.Steer, k.Steer.GetId()
	case *loopv1.SignalRequest_FinishEarly:
		kind.Kind, kind.Subject = ledger.Early, k.FinishEarly.GetEntryId()
	case *loopv1.SignalRequest_Decision:
		kind.Kind, kind.Subject = ledger.Decision, k.Decision.GetToolMessageId()
		if size := int(k.Decision.GetBatchSize()); size > 1 {
			kind.Batch, kind.Size = k.Decision.GetResolutionId(), size
		}
	case *loopv1.SignalRequest_ToolResult:
		kind.Kind, kind.Subject = ledger.Result, k.ToolResult.GetDispatchId()
	case *loopv1.SignalRequest_ToolInput:
		kind.Kind, kind.Subject = ledger.Input, k.ToolInput.GetDispatchId()
	default:
		w.t.Fatalf("unexpected signal %T", k)
	}
	receipt, err := w.ledger("").Signal(context.Background(), kind)
	w.ok(err)
	return receipt.Status
}

func (w *world) until(what string, done func() bool) {
	w.t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		w.mu.Lock()
		ok := done()
		w.mu.Unlock()
		if ok {
			return
		}
	}
	w.t.Fatalf("no %s, events: %v", what, w.events)
}

// event waits for an event of some kind and returns it.
func event[T any](w *world, pick func(*loopv1.TurnEvent) *T) (out *T) {
	w.t.Helper()
	w.until(fmt.Sprintf("%T", out), func() bool {
		for _, e := range w.events {
			if out = pick(e); out != nil {
				return true
			}
		}
		return false
	})
	return out
}

func (w *world) finished(status, reason string) *loopv1.Finished {
	w.t.Helper()
	f := event(w, (*loopv1.TurnEvent).GetFinished)
	if f.GetStatus() != status || f.GetReason() != reason {
		w.t.Fatalf("finished %v, want %s %s", f, status, reason)
	}
	w.is(fmt.Sprintf(`{"s":%q,"r":%q}`, status, reason), `SELECT jsonb_build_object('s', status, 'r', completion_reason) FROM agent_operations WHERE id = 'op'`)
	w.is("null", `SELECT metadata -> 'runningOperation' FROM topics WHERE id = 'tpc'`)
	return f
}

func says(text string, calls ...string) reply {
	return func(context.Context, *Request) (*provider.Completion, error) {
		c := &provider.Completion{Content: text, FinishReason: "stop", Usage: js.Obj("cost", 0.25, "totalInputTokens", 10.0, "totalOutputTokens", 5.0, "totalTokens", 15.0)}
		for i, call := range calls {
			name, arguments, _ := strings.Cut(call, " ")
			c.FinishReason = "tool_calls"
			c.ToolCalls = append(c.ToolCalls, js.Obj("function", js.Obj("arguments", arguments, "name", "files____"+name+"____builtin"), "id", fmt.Sprintf("call_%s_%d", name, i), "type", "function"))
		}
		return c, nil
	}
}

func gives(content string) tool {
	return func(_ context.Context, _ *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{Content: content, Success: true}}})
	}
}

// sent is a request as "role: content" lines.
func (w *world) sent(n int) string {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.requests) <= n {
		w.t.Fatalf("only %d requests", len(w.requests))
	}
	var out []string
	for _, m := range list(w.requests[n].Payload.Get("messages")) {
		text, _, _ := strings.Cut(js.ToString(obj(m).Get("content")), "\n\n<!-- SYSTEM CONTEXT")
		if strings.HasPrefix(text, "<runtime_context") {
			continue
		}
		text, _, _ = strings.Cut(text, "\n\nNative media")
		line := str(obj(m).Get("role")) + ": " + text
		if calls := list(obj(m).Get("tool_calls")); len(calls) > 0 {
			line += fmt.Sprintf(" +%d", len(calls))
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

func (w *world) equal(got, want any) {
	w.t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		w.t.Fatalf("got  %v\nwant %v", got, want)
	}
}

func TestAnswer(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("hello")}
	w.start(w.request())
	w.engine()
	f := w.finished("done", "done")
	w.equal(f.GetFinalMessageId(), "a1")
	w.is(`{"c":"hello","m":"m"}`, `SELECT jsonb_build_object('c', content, 'm', model) FROM messages WHERE id = 'a1'`)
	w.is(`{"llm":1,"cost":0.25,"steps":1}`, `SELECT jsonb_build_object('llm', llm_calls, 'cost', total_cost, 'steps', step_count) FROM agent_operations WHERE id = 'op'`)
	w.is(`"a1"`, `SELECT metadata #> '{loopBranch,tailMessageId}' FROM topics WHERE id = 'tpc'`)
	w.equal(w.sent(0), "system: Be brief.\nuser: hi")
}

func TestToolsRunAndTheModelReadsTheirResults(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {"path":"a"}`, `read {"path":"b"}`), says("done")}
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return gives("content of "+r.GetArgumentsJson())(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +2\ntool: content of {\"path\":\"a\"}\ntool: content of {\"path\":\"b\"}")
	w.is(`[{"r":"user","p":null},{"r":"assistant","p":null},{"r":"tool","p":"a1"},{"r":"tool","p":"a1"},{"r":"assistant","p":"a1"}]`,
		`SELECT jsonb_agg(jsonb_build_object('r', role, 'p', parent_id) ORDER BY created_at, id <> 'q') FROM messages`)
	w.is(`{"llm":2,"tools":2,"steps":3}`, `SELECT jsonb_build_object('llm', llm_calls, 'tools', tool_calls, 'steps', step_count) FROM agent_operations WHERE id = 'op'`)
}

func TestApproval(t *testing.T) {
	for _, kind := range []string{"approve", "reject", "reject_continue", "answer", "skip"} {
		t.Run(kind, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("may I?", `remove {"path":"a"}`), says("done")}
			w.tools["remove"] = gives("removed")
			w.start(w.request())
			w.engine()
			asked := event(w, (*loopv1.TurnEvent).GetApprovalRequested)
			w.equal(asked.GetAssistantMessageId(), "a1")
			card := asked.GetToolMessageIds()[0]
			w.is(`"waiting_for_human"`, `SELECT status FROM agent_operations WHERE id = 'op'`)
			w.is(`"pending"`, `SELECT intervention -> 'status' FROM message_plugins WHERE id = $1`, card)
			w.is(`2`, `SELECT to_jsonb(step_count) FROM agent_operations WHERE id = 'op'`)
			w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{
				Kind: kind, ToolMessageId: card, ResolutionId: "r1", Reason: "because", Answer: &loopv1.ToolAnswer{Content: "blue", StateJson: `{"askUserAnswers":{"c":"blue"}}`},
			}}})
			status := "done"
			if kind == "reject" {
				status = "interrupted"
			}
			w.finished(status, status)
			want := map[string]string{
				"approve":         `{"c":"removed","s":"approved"}`,
				"reject":          `{"c":"User reject this tool calling with reason: because","s":"rejected"}`,
				"reject_continue": `{"c":"User reject this tool calling with reason: because","s":"rejected"}`,
				"answer":          `{"c":"blue","s":"approved"}`,
				"skip":            `{"c":"blue","s":"rejected"}`,
			}[kind]
			w.is(want, `SELECT jsonb_build_object('c', m.content, 's', p.intervention -> 'status') FROM messages m JOIN message_plugins p USING (id) WHERE m.id = $1`, card)
			w.equal(len(w.calls), map[bool]int{true: 1}[kind == "approve"])
			if kind == "reject" {
				w.equal(len(w.requests), 1)
			} else {
				w.equal(strings.Contains(w.sent(1), "tool: "), true)
			}
		})
	}
}

// An empty state is stored, and none leaves the row alone.
func TestTheStateOfAnAnswer(t *testing.T) {
	for state, want := range map[string]string{"": "null", "{}": "{}"} {
		t.Run(want, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("may I?", `remove {}`), says("done")}
			w.start(w.request())
			w.engine()
			card := event(w, (*loopv1.TurnEvent).GetApprovalRequested).GetToolMessageIds()[0]
			w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{
				Kind: "skip", ToolMessageId: card, ResolutionId: "r1", Answer: &loopv1.ToolAnswer{Content: "no", StateJson: state},
			}}})
			w.finished("done", "done")
			w.is(want, `SELECT state FROM message_plugins WHERE id = $1`, card)
		})
	}
}

func TestSteerJoinsBetweenSteps(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("done")}
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		for _, text := range []string{"one", "two"} {
			w.signal(text, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{Id: text, Text: text, SentAtMs: 1767323045000, TimeZone: "Asia/Shanghai"}}})
		}
		return gives("x")(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +1\ntool: x\nuser: one\n\ntwo")
	w.is(`{"c":"one\n\ntwo","s":true,"t":{"time":"2026-01-02T11:04:05+08:00","timezone":"Asia/Shanghai"}}`,
		`SELECT jsonb_build_object('c', content, 's', metadata -> 'steer', 't', metadata -> 'sentAt') FROM messages WHERE role = 'user' AND id <> 'q'`)
	// It follows the answer that made the calls, never the result of one.
	w.is(`true`, `SELECT to_jsonb(p.role = 'assistant' AND p.tools IS NOT NULL) FROM messages m JOIN messages p ON p.id = m.parent_id WHERE m.role = 'user' AND m.id <> 'q'`)
}

// The host looks for the ID of each message it handed over, to learn that it is
// stored.
func TestSteersThatBecomeOneAreAllAcknowledged(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("done")}
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		for _, id := range []string{"one", "two"} {
			w.signal(id, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{
				Id: id, Text: id, SentAtMs: 1767323045000, MetadataJson: `{"loopLink":{"queuedEntryIds":["` + id + `"]}}`,
			}}})
		}
		return gives("x")(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.is(`["one","two"]`, `SELECT metadata #> '{loopLink,queuedEntryIds}' FROM messages WHERE role = 'user' AND id <> 'q'`)
}

// The rich text of a message stays with it. Two messages that became one have
// none, because neither describes the text of both.
func TestSteerKeepsItsRichText(t *testing.T) {
	const rich = `{"root":{"children":[],"type":"root"}}`
	for name, want := range map[string]string{"one": rich, "one,two": `null`} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("", `read {}`), says("done")}
			w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
				for _, text := range strings.Split(name, ",") {
					w.signal(text, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{Id: text, Text: text, EditorDataJson: rich}}})
				}
				return gives("x")(ctx, r, receive)
			}
			w.start(w.request())
			w.engine()
			w.finished("done", "done")
			w.is(want, `SELECT coalesce(editor_data, 'null') FROM messages WHERE role = 'user' AND id <> 'q'`)
		})
	}
}

// A message that joins the turn gets the limits on repeated calls anew.
func TestSteerRenewsTheLimitsOnRepeatedCalls(t *testing.T) {
	const before, after = 12, 12 // together more than the limit, alone less
	w := newWorld(t)
	for range before + after {
		w.replies = append(w.replies, says("", `read {}`))
	}
	w.replies = append(w.replies, says("done"))
	ran := 0
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		if ran++; ran == before {
			w.signal("more", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{Id: "more", Text: "keep going"}}})
		}
		return gives("x")(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(ran, before+after)
	w.equal(len(w.requests), before+after+1)
}

func TestSteerAfterTheLastReplyGoesBack(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		w.signal("late", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Steer{Steer: &loopv1.Steer{Id: "late", Text: "late"}}})
		return says("done")(ctx, r)
	}}
	w.start(w.request())
	w.engine()
	f := w.finished("done", "done")
	w.equal(len(f.GetSteers()), 1)
	w.equal(f.GetSteers()[0].GetId(), "late")
}

func TestStopWhileTheModelWrites(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{Reason: "user"}}})
		<-ctx.Done()
		return &provider.Completion{Content: "half an ans"}, ctx.Err()
	}}
	w.start(w.request())
	w.engine()
	w.finished("interrupted", "interrupted")
	w.is(`{"c":"half an ans","i":true}`, `SELECT jsonb_build_object('c', content, 'i', metadata -> 'interruptedMidStream') FROM messages WHERE id = 'a1'`)
}

func TestStopWhileAToolRuns(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`)}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, _ func(*loopv1.ExecuteToolEvent) error) error {
		w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
		<-ctx.Done()
		return ctx.Err()
	}
	w.start(w.request())
	w.engine()
	cancelled := event(w, (*loopv1.TurnEvent).GetToolCancelled)
	w.equal(cancelled.GetDispatchIds(), []string{"a1/0"})
	w.finished("interrupted", "interrupted")
	w.is(`"Tool execution was aborted by user."`, `SELECT content FROM messages WHERE role = 'tool'`)
}

// Like in LobeHub, a stop does not wait for what the tool says about it.
func TestStopWhileAToolFinishes(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`)}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, send func(*loopv1.ExecuteToolEvent) error) error {
		w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
		return send(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{DispatchId: r.DispatchId, Content: "written", Success: true}}})
	}
	w.start(w.request())
	w.engine()
	w.finished("interrupted", "interrupted")
	w.is(`{"content":"Tool execution was aborted by user.","intervention":{"runtimeType":"server","status":"aborted"}}`, `SELECT jsonb_build_object('content', m.content, 'intervention', p.intervention) FROM messages m JOIN message_plugins p USING (id)`)
}

// A card of an earlier turn that nobody answered is not part of this one.
func TestAStopLeavesTheCardsOfEarlierTurns(t *testing.T) {
	w := newWorld(t)
	w.exec(`INSERT INTO messages (id, role, content, user_id, topic_id, parent_id) VALUES ('a0', 'assistant', 'may I?', 'u', 'tpc', NULL), ('t0', 'tool', '', 'u', 'tpc', 'a0')`)
	w.exec(`INSERT INTO message_plugins (id, user_id, tool_call_id, identifier, api_name, arguments, type, intervention) VALUES ('t0', 'u', 'c0', 'files', 'remove', '{}', 'builtin', '{"status":"pending"}')`)
	w.replies = []reply{says("", `write {}`)}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, _ func(*loopv1.ExecuteToolEvent) error) error {
		w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
		<-ctx.Done()
		return ctx.Err()
	}
	r := w.request()
	call := `{"id":"c0","identifier":"files","apiName":"remove","arguments":"{}","type":"builtin"}`
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `"messages":[`, `"messages":[`+
		`{"id":"a0","role":"assistant","content":"may I?","tools":[`+call+`],"createdAt":1767323000000,"updatedAt":1767323000000},`+
		`{"id":"t0","role":"tool","content":"","parentId":"a0","tool_call_id":"c0","plugin":`+call+`,"pluginIntervention":{"status":"pending"},"createdAt":1767323000001,"updatedAt":1767323000001},`, 1)
	w.start(r)
	w.engine()
	w.finished("interrupted", "interrupted")
	w.is(`{"content":"","status":"pending"}`, `SELECT jsonb_build_object('content', m.content, 'status', p.intervention -> 'status') FROM messages m JOIN message_plugins p USING (id) WHERE m.id = 't0'`)
	w.is(`"aborted"`, `SELECT intervention -> 'status' FROM message_plugins WHERE id <> 't0'`)
}

func TestADeviceCall(t *testing.T) {
	w := newWorld(t)
	r := w.request()
	tool := r.Toolset.Tools[0]
	tool.Executor = "device"
	w.ok(w.ledger("").SaveCatalog(context.Background(), "hash", []byte(`{"files":`+tool.ManifestJson+`}`)))
	r.Toolset.CatalogHash, tool.ManifestJson = "hash", ""
	r.Toolset.Device = &loopv1.Device{Id: "laptop", WorkingDirectory: "/work"}
	r.Limits = &loopv1.TurnLimits{ResultMaxLength: 500}
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, "{", `{"deviceRun":{"sandbox":true},`, 1)
	stopped := make(chan error, 1)
	var late atomic.Int64
	w.replies = []reply{says("", `write {"timeout":5000}`)}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		until, _ := ctx.Deadline()
		late.Store(int64(until.Sub(time.UnixMilli(r.GetDeadlineMs()))))
		w.signal("stop", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
		<-ctx.Done()
		stopped <- context.Cause(ctx)
		return gives("written before it could be stopped")(ctx, r, receive)
	}
	w.start(r)
	w.engine()
	w.finished("interrupted", "interrupted")
	w.equal(errors.Is(<-stopped, ErrStopped), true)
	w.is(`"Tool execution was aborted by user."`, `SELECT content FROM messages WHERE role = 'tool'`)
	runtime, err := js.Parse(w.calls[0].GetRuntimeJson())
	w.ok(err)
	w.equal(string(js.Stringify(obj(runtime).Get("device"))),
		`{"sandbox":true,"id":"laptop","workingDirectory":"/work","knownToolIds":["files"],"enabledToolIds":["files"],"resultMaxLength":500,"timeoutMs":5000}`)
	w.equal(time.Duration(late.Load()).Round(time.Second), 60*time.Second)
	w.equal(strings.Contains(w.calls[0].GetManifestJson(), `"identifier":"files"`), true)
}

// A run whose device is open works on the one the model picks last.
func TestTheModelPicksADevice(t *testing.T) {
	w := newWorld(t)
	r := w.request()
	pick, read := proto.CloneOf(r.Toolset.Tools[0]), r.Toolset.Tools[0]
	pick.Identifier, read.Executor = "picker", "device"
	pick.ManifestJson = strings.Replace(pick.ManifestJson, read.Identifier, "picker", 1)
	r.Toolset.Tools, r.Toolset.EnabledIds = append(r.Toolset.Tools, pick), append(r.Toolset.EnabledIds, "picker")
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, "{", `{"deviceRun":{"sandbox":true,"scope":"workspace"},`, 1)
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `"input":{`, `"input":{"contextReplay":{"actorId":"u","runtimeContext":{"environment":"auto","replyLanguage":""}},`, 1)
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		c, err := says("", `write {}`)(ctx, r)
		obj(obj(c.ToolCalls[0]).Get("function")).Set("name", "picker____write____builtin")
		return c, err
	}, says("", `read {}`), says("done")}
	w.tools["write"] = func(_ context.Context, _ *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{
			Content: "ok", Success: true, MaterialsPatchJson: `{"device":{"id":"laptop","platform":"linux","scope":"personal","systemInfo":{"homePath":"/me","workingDirectory":"/work"}}}`,
		}}})
	}
	w.tools["read"] = gives("x")
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.calls), 2)
	for i, told := range []bool{false, true, true} {
		asked := string(js.Stringify(w.requests[i].Payload.Get("messages")))
		w.equal(strings.Contains(asked, `{\"environment\":\"auto\",\"deviceId\":\"laptop\",\"replyLanguage`), told)
	}
	runtime := must(js.Parse(w.calls[1].GetRuntimeJson())).(object)
	device := obj(runtime.Get("device"))
	w.equal(string(js.Stringify([]any{device.Get("id"), device.Get("workingDirectory"), device.Get("scope")})), `["laptop","/work","personal"]`)
	step := obj(runtime.Get("step"))
	w.equal(string(js.Stringify([]any{step.Get("device"), step.Get("deviceScope")})),
		`[{"id":"laptop","platform":"linux","systemInfo":{"homePath":"/me","workingDirectory":"/work"}},"personal"]`)
}

func TestADeviceCallMovesToAnotherWorker(t *testing.T) {
	w := newWorld(t)
	r := w.request()
	r.Toolset.Tools[0].Executor = "device"
	cause := make(chan error, 1)
	started := make(chan struct{})
	var calls atomic.Int64
	w.replies = []reply{says("", `write {}`), says("done")}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		if calls.Add(1) > 1 {
			return gives("written")(ctx, r, receive)
		}
		close(started)
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	}
	w.start(r)
	_, kill := w.engine()
	<-started
	kill()
	w.equal(errors.Is(<-cause, ErrStopped), false)
	key := durable.Prefix(w.dep, durable.Partition("op")) + "run:"
	w.ok(w.redis.HSet(context.Background(), key+digestOf("op")+":head", "leaseUntil", 0).Err())
	w.ok(w.redis.ZAdd(context.Background(), key+"due", redis.Z{Member: "op"}).Err())
	w.engine()
	w.finished("done", "done")
	w.is(`"written"`, `SELECT content FROM messages WHERE role = 'tool'`)
}

// A command can end while somebody looks whether it did.
func TestACommandThatEndsDuringItsCall(t *testing.T) {
	w := newWorld(t)
	r := w.request()
	r.Toolset.Tools[0].Executor = "device"
	w.replies = []reply{says("", `write {}`), says("done")}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		if len(r.GetContinuation()) > 0 {
			return gives("written")(ctx, r, receive)
		}
		w.signal("end", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_ToolInput{ToolInput: &loopv1.ToolInput{DispatchId: r.GetDispatchId(), AnswerJson: "{}"}}})
		time.Sleep(300 * time.Millisecond)
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{
			Reason: "remote", Continuation: []byte("more"), NextCheckMs: time.Now().Add(time.Minute).UnixMilli(),
		}}})
	}
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.is(`"written"`, `SELECT content FROM messages WHERE role = 'tool'`)
}

func TestModelErrorsAreRetriedAndThenShown(t *testing.T) {
	w := newWorld(t)
	fails := func(context.Context, *Request) (*provider.Completion, error) {
		return nil, &provider.Failure{Type: "InvalidProviderAPIKey", Message: "no key", Detail: js.Obj("errorType", "InvalidProviderAPIKey", "error", js.Obj("message", "no key"), "provider", "p")}
	}
	w.replies = []reply{func(context.Context, *Request) (*provider.Completion, error) {
		return nil, &provider.Failure{Type: "ProviderBizError", Message: "busy", Status: 529, Detail: js.Obj("errorType", "ProviderBizError", "error", js.Obj("message", "overloaded", "status", 529.0), "provider", "p")}
	}, fails}
	w.start(w.request())
	w.engine()
	f := w.finished("error", "error")
	w.equal(len(w.requests), 2)
	w.is(`"InvalidProviderAPIKey"`, `SELECT error -> 'type' FROM messages WHERE id = 'a1'`)
	w.equal(strings.Contains(f.GetErrorJson(), "InvalidProviderAPIKey"), true)
}

// Trying again would use up the same limit. What the user saw of it stays.
func TestThinkingThatUsesUpTheLimitIsKept(t *testing.T) {
	for _, thinking := range []string{"let me see", ""} {
		t.Run(thinking, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{func(context.Context, *Request) (*provider.Completion, error) {
				return &provider.Completion{Thinking: thinking, FinishReason: "max_tokens"}, &provider.Failure{
					Type: "ModelOutputLimitReached", Name: "ModelOutputLimitError", Message: "used up", Detail: js.Obj("errorType", "ModelOutputLimitReached"),
				}
			}}
			w.start(w.request())
			w.engine()
			w.finished("error", "error")
			w.equal(len(w.requests), 1)
			want := `{"content":"","reasoning":{"content":"let me see"},"interrupted":true,"type":"ModelOutputLimitReached"}`
			if thinking == "" {
				want = `{"content":"...","reasoning":null,"interrupted":null,"type":"ModelOutputLimitReached"}`
			}
			w.is(want, `SELECT jsonb_build_object('content', content, 'reasoning', reasoning, 'interrupted', metadata -> 'interruptedMidStream', 'type', error -> 'type') FROM messages WHERE id = 'a1'`)
		})
	}
}

func TestAnotherWorkerTakesOver(t *testing.T) {
	w := newWorld(t)
	started := make(chan struct{}, 2)
	w.replies = []reply{says("", `write {}`), func(ctx context.Context, _ *Request) (*provider.Completion, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}, says("done")}
	w.tools["write"] = gives("written")
	w.start(w.request())
	_, kill := w.engine()
	<-started
	kill()
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.calls), 1)
	w.equal(w.sent(1), w.sent(2))
}

func TestDrainLetsTheModelFinish(t *testing.T) {
	w := newWorld(t)
	started, finish := make(chan struct{}), make(chan struct{})
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		close(started)
		select {
		case <-finish:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return says("", `write {}`)(ctx, r)
	}, says("done")}
	w.tools["write"] = gives("written")
	w.start(w.request())
	leave, _ := w.engine()
	<-started
	left := make(chan struct{})
	go func() { leave(); close(left) }()
	time.Sleep(50 * time.Millisecond)
	close(finish)
	<-left
	w.equal(len(w.requests), 1)
	w.equal(len(w.calls), 0)
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.requests), 2)
}

func TestATurnThatKeepsLosingItsWorkerIsGivenUp(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("never")}
	w.start(w.request())
	for range ledger.MaxCrashes {
		claim, _, err := w.ledger("").Next(context.Background(), nil, false)
		w.ok(err)
		// The worker dies, and the lease ends.
		key := durable.Prefix(w.dep, durable.Partition("op")) + "run:"
		w.ok(w.redis.HSet(context.Background(), key+digestOf("op")+":head", "leaseUntil", 0).Err())
		w.ok(w.redis.ZAdd(context.Background(), key+"due", redis.Z{Member: claim.Turn}).Err())
	}
	w.engine()
	w.finished("abandoned", "lease_expired")
	w.equal(len(w.requests), 0)
	w.is(`{"body":{"message":"Operation abandoned: lease_expired","reason":"lease_expired"},"message":"Operation abandoned: lease_expired","type":"OperationInactivityTimeout"}`,
		`SELECT error FROM messages WHERE id = 'a1'`)
}

func TestDeletedConversation(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		w.exec(`DELETE FROM topics`)
		return says("hello")(ctx, r)
	}}
	w.start(w.request())
	w.engine()
	f := event(w, (*loopv1.TurnEvent).GetFinished)
	w.equal(f.GetStatus(), "error")
	// The host takes the end only once the operation has one.
	w.is(`{"s":"error","t":null}`, `SELECT jsonb_build_object('s', status, 't', topic_id) FROM agent_operations WHERE id = 'op' AND completed_at IS NOT NULL`)
}

// Without its catalog the turn would go on with other tools.
func TestAMissingCatalogEndsTheTurn(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("never")}
	r := w.request()
	r.Toolset.CatalogHash = "gone"
	w.start(r)
	w.engine()
	w.finished("error", "error")
	w.equal(len(w.requests), 0)
}

func TestLostRights(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
		w.mu.Lock()
		w.denied = "not a member"
		w.mu.Unlock()
		return says("", `write {}`)(ctx, r)
	}}
	w.tools["write"] = gives("written")
	w.start(w.request())
	w.engine()
	w.finished("error", "error")
	w.equal(len(w.calls), 0)
}

func TestAsyncToolAnswersThroughASignal(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`), says("done")}
	w.tools["write"] = func(_ context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{Reason: "child", ChildTurnId: "op2", RequestJson: `{"state":{"threadId":"thd"}}`}}})
	}
	w.start(w.request())
	w.engine()
	parked := event(w, (*loopv1.TurnEvent).GetParked)
	w.equal(parked.GetStatus(), "waiting_for_async_tool")
	w.is(`{"s":"waiting_for_async_tool","i":"async_tool"}`, `SELECT jsonb_build_object('s', status, 'i', interruption -> 'reason') FROM agent_operations WHERE id = 'op'`)
	w.is(`{"threadId":"thd"}`, `SELECT state FROM message_plugins`)
	w.signal("r", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_ToolResult{ToolResult: &loopv1.ToolResult{DispatchId: "a1/0", Content: "child says", Success: true}}})
	w.finished("done", "done")
	event(w, (*loopv1.TurnEvent).GetResumed)
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +1\ntool: child says")
	// Only calls that somebody waited for count, as in the previous engine.
	w.is(`0`, `SELECT tool_calls FROM agent_operations WHERE id = 'op'`)
}

// No step is left to end such a turn. Its thread takes no message before.
func TestAStopEndsATurnThatWaitsForAChild(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`)}
	w.tools["write"] = child(`{"threadId":"thd","status":"running"}`)
	w.start(w.request())
	w.engine()
	w.equal(event(w, (*loopv1.TurnEvent).GetParked).GetStatus(), "waiting_for_async_tool")
	w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
	w.finished("interrupted", "interrupted")
	w.is(`{"s":"interrupted","r":"interrupted","i":"async_tool","ended":true}`,
		`SELECT jsonb_build_object('s', status, 'r', completion_reason, 'i', interruption -> 'reason', 'ended', completed_at IS NOT NULL) FROM agent_operations WHERE id = 'op'`)
	w.equal(len(w.requests), 1)
}

// What a member of the group said follows everything its supervisor did, also
// what the supervisor did afterwards.
func TestAMemberSpeaks(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`), says("", `read {}`), says("done")}
	w.tools["read"] = gives("x")
	w.tools["write"] = func(_ context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{Reason: "child", ChildTurnId: "op2"}}})
	}
	w.start(w.request())
	w.engine()
	event(w, (*loopv1.TurnEvent).GetParked)
	w.signal("r", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_ToolResult{ToolResult: &loopv1.ToolResult{
		DispatchId: "a1/0", Content: "spoke", Success: true,
		MessagesJson: `[{"id":"m1","role":"assistant","content":"I say 42.","agentId":"helper","parentId":"a1","createdAt":1767323046000,"metadata":{"orchestrationRole":"member"}}]`,
	}}})
	w.finished("done", "done")
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +1\ntool: spoke\nassistant: I say 42.")
	w.equal(w.sent(2), "system: Be brief.\nuser: hi\nassistant:  +1\ntool: spoke\nassistant:  +1\ntool: x\nassistant: I say 42.")
	w.is(`0`, `SELECT count(*) FROM messages WHERE id = 'm1'`) // The host stored it.
}

// Tools that an earlier turn activated are there from the first request on.
func TestToolsOfEarlierTurnsStayActivated(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `look {}`), says("done")}
	w.replies[0] = func(context.Context, *Request) (*provider.Completion, error) {
		return &provider.Completion{FinishReason: "tool_calls", ToolCalls: []object{js.Obj("function", js.Obj("arguments", "{}", "name", "more____look"), "id", "c", "type", "function")}}, nil
	}
	w.tools["look"] = gives("x")
	r := w.request()
	r.Toolset.Tools = append(r.Toolset.Tools, &loopv1.Tool{
		Identifier: "more", Source: "builtin", Executor: "server",
		ManifestJson: `{"identifier":"more","meta":{"title":"More"},"type":"builtin","api":[{"name":"look","description":"Looks","parameters":{"type":"object","properties":{}}}]}`,
	})
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `{"input"`, `{"activatedStepTools":[{"activatedAtStep":0,"id":"more","source":"discovery"}],"input"`, 1)
	estimate := &Engine{Config: Config{Snapshots: w, Names: rules.ToolNames{MaxLength: 64}, Now: time.Now, Mark: func() string { return "mark" }, Log: slog.Default()}}
	with, err := estimate.Estimate(context.Background(), r)
	w.ok(err)
	fewer := proto.Clone(r).(*loopv1.StartRequest)
	fewer.Context.MaterialsJson = w.request().Context.MaterialsJson
	without, err := estimate.Estimate(context.Background(), fewer)
	w.ok(err)
	if with.GetInput() <= without.GetInput() {
		t.Fatalf("the estimate %d misses the activated tool: %d without", with.GetInput(), without.GetInput())
	}
	w.start(r)
	w.engine()
	w.finished("done", "done")
	var names []string
	for _, tool := range list(w.requests[0].Payload.Get("tools")) {
		names = append(names, str(obj(obj(tool).Get("function")).Get("name")))
	}
	w.equal(names, []string{"files____read____builtin", "files____write____builtin", "files____remove____builtin", "more____look"})
	w.equal(w.calls[0].GetApiName(), "look")
}

// Auto picks a model for the request. Everything a person or the model itself
// sees names the one that was selected.
func TestTheSelectedModelIsShown(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("done")}
	w.tools["read"] = gives("x")
	r := w.request()
	r.Context.MaterialsJson = strings.Replace(strings.Replace(r.Context.MaterialsJson, `"systemRole":"Be brief."`, `"systemRole":"Be brief. {{model}}"`, 1),
		`"cards":[{"id":"m",`, `"cards":[{"id":"m","maxOutput":128000,"displayName":"The Real One",`, 1)
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `"model":{`, `"model":{"requested":{"model":"auto","modelDisplayName":"Auto","cards":[{"id":"auto","providerId":"p"}]},`, 1)
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.requests), 2)
	for _, sent := range w.requests {
		w.equal(sent.Route.GetModel(), "m")
		w.equal(sent.Payload.Get("model"), "m")
		w.equal(sent.Payload.Has("max_tokens"), false) // The card of the selected model decides.
		if text := string(js.Stringify(sent.Payload.Get("messages"))); strings.Contains(text, "The Real One") {
			t.Fatal("the model reads what serves it: ", text)
		}
	}
	w.is(`["auto"]`, `SELECT jsonb_agg(DISTINCT model) FROM messages WHERE role = 'assistant'`)
	w.is(`"auto"`, `SELECT model FROM agent_operations WHERE id = 'op'`)
	for _, u := range w.shown {
		if u.Kind == "stream_start" {
			w.equal(obj(u.Data).Get("model"), "auto")
		}
	}
}

// What a model gets of its own reasoning depends on the model that serves the
// turn, not on the name that was selected.
func TestTheServingModelDecidesOnReasoning(t *testing.T) {
	for _, selected := range []string{"auto", "an-alias"} {
		for model, kept := range map[string]bool{"deepseek-v4-pro": true, "gpt-4o": false} {
			t.Run(selected+" as "+model, func(t *testing.T) {
				w := newWorld(t)
				w.replies = []reply{says("done")}
				r := w.request()
				r.Route.Provider, r.Route.Model = "lobehub", model
				for _, change := range [][2]string{
					{`"messages":[`, `"messages":[{"id":"q0","role":"user","content":"before"},{"id":"a0","role":"assistant","content":"yes","reasoning":{"content":"because"}},`},
					{`"cards":[{"id":"m","providerId":"p"`, `"cards":[{"id":"` + model + `","providerId":"lobehub"`},
					{`"model":{`, `"model":{"requested":{"model":"` + selected + `","cards":[{"id":"` + selected + `","providerId":"lobehub"}]},`},
				} {
					r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, change[0], change[1], 1)
				}
				w.start(r)
				w.engine()
				w.finished("done", "done")
				sent := w.requests[0].Payload
				w.equal(strings.Contains(string(js.Stringify(sent.Get("messages"))), "because"), kept)
				w.equal(sent.Get("preserveThinking") == true, kept)
			})
		}
	}
}

// Whoever chooses another model does so for the next request. The answer that is
// being written stays one of the model that writes it.
func TestAnotherModelIsChosenDuringAnAnswer(t *testing.T) {
	choose := func(w *world) {
		w.signal("switch", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_SwitchModel{SwitchModel: &loopv1.SwitchModel{
			Route:              &loopv1.ModelRoute{Provider: "p2", Model: "m2", ApiType: "openai", CardJson: `{"pricing":{"units":[{"name":"textInput","rate":9,"strategy":"fixed","unit":"millionTokens"}]}}`},
			MaterialsPatchJson: `{"model":{"facts":{"cards":[{"id":"m2","providerId":"p2"}]}}}`,
		}}})
	}
	models := func(w *world) (out []string) {
		for _, sent := range w.requests {
			w.equal(sent.Payload.Get("model"), sent.Route.GetModel())
			out = append(out, sent.Route.GetModel())
		}
		return out
	}

	t.Run("that calls a tool", func(t *testing.T) {
		w := newWorld(t)
		w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
			choose(w)
			// The worker should hear of it before the answer ends.
			time.Sleep(200 * time.Millisecond)
			return says("", `read {}`)(ctx, r)
		}, says("done")}
		w.tools["read"] = gives("x")
		w.start(w.request())
		w.engine()
		w.finished("done", "done")
		w.equal(models(w), []string{"m", "m2"})
		w.is(`["m","m2"]`, `SELECT jsonb_agg(model ORDER BY created_at, id) FROM messages WHERE role = 'assistant'`)
		w.is(`["p/m","p2/m2"]`, `SELECT jsonb_agg(concat(m ->> 'provider', '/', m ->> 'model')) FROM agent_operations, jsonb_array_elements(cost -> 'llm' -> 'byModel') m WHERE id = 'op'`)
	})

	t.Run("that fails", func(t *testing.T) {
		w := newWorld(t)
		w.replies = []reply{func(context.Context, *Request) (*provider.Completion, error) {
			choose(w)
			time.Sleep(200 * time.Millisecond)
			return nil, &provider.Failure{Type: "ProviderBizError", Message: "busy", Status: 529, Detail: js.Obj("errorType", "ProviderBizError", "error", js.Obj("message", "overloaded", "status", 529.0), "provider", "p")}
		}, says("done")}
		w.start(w.request())
		w.engine()
		w.finished("done", "done")
		w.equal(models(w), []string{"m", "m2"})
		w.is(`["m2"]`, `SELECT jsonb_agg(model) FROM messages WHERE role = 'assistant'`)
	})

	t.Run("that is the last one", func(t *testing.T) {
		w := newWorld(t)
		w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
			choose(w)
			time.Sleep(200 * time.Millisecond)
			return says("done")(ctx, r)
		}}
		w.start(w.request())
		w.engine()
		w.finished("done", "done")
		w.is(`"m"`, `SELECT model FROM agent_operations WHERE id = 'op'`)
	})
}

// Results that arrive together each know the plan from before. The host puts
// their changes together.
func TestChangesOfOneRoundAreMerged(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {"path":"a"}`, `read {"path":"b"}`), says("", `read {"path":"c"}`), says("done")}
	w.tools["read"] = func(_ context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		path := str(must(js.Parse(r.GetArgumentsJson())).(object).Get("path"))
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{
			Content: path, Success: true, MaterialsPatchJson: `{"toolRun":"` + path + `"}`,
		}}})
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.refreshed), 1) // One change alone needs no merging.
	patches := string(js.Stringify(w.refreshed[0].Get("patches")))
	if patches != `[{"toolRun":"a"},{"toolRun":"b"}]` && patches != `[{"toolRun":"b"},{"toolRun":"a"}]` {
		t.Fatal(patches)
	}
	last := must(js.Parse(w.calls[2].GetRuntimeJson())).(object)
	w.equal(last.Get("run"), "merged")
}

func TestFinishEarly(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("never")}
	w.tools["read"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		w.signal("e", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_FinishEarly{FinishEarly: &loopv1.FinishEarly{EntryId: "entry"}}})
		return gives("x")(ctx, r, receive)
	}
	w.start(w.request())
	w.engine()
	f := w.finished("done", "done")
	w.equal(f.GetFinishEarlyEntryId(), "entry")
	w.equal(len(w.requests), 1)
	w.is(`1`, `SELECT count(*) FROM messages WHERE role = 'assistant'`)
}

func digestOf(id string) string {
	return strings.TrimPrefix(durable.TurnKey("x", id), durable.Prefix("x", durable.Partition(id))+"turn:")
}

// rows is everything the turn left in the database, without the times.
func (w *world) rows() string {
	return w.read(`SELECT jsonb_build_object(
		'messages', (SELECT jsonb_agg(jsonb_build_object('id', m.id, 'role', role, 'content', content, 'parent', parent_id, 'group', message_group_id, 'tools', tools, 'error', m.error,
			'metadata', m.metadata, 'state', p.state, 'intervention', p.intervention, 'pluginError', p.error) ORDER BY m.id) FROM messages m LEFT JOIN message_plugins p USING (id)),
		'groups', (SELECT jsonb_agg(jsonb_build_object('id', id, 'content', content, 'type', type)) FROM message_groups),
		'operation', (SELECT jsonb_build_object('status', status, 'reason', completion_reason, 'llm', llm_calls, 'tools', tool_calls, 'steps', step_count, 'cost', total_cost, 'approvals', human_interventions) FROM agent_operations),
		'topic', (SELECT jsonb_build_object('status', status, 'usage', usage, 'branch', metadata -> 'loopBranch') FROM topics))`)
}

// A worker that dies around any change leaves the same rows as one that lives.
func TestPowerCuts(t *testing.T) {
	scenario := func(t *testing.T, cut int) (string, int, []string) {
		w := newWorld(t)
		trace := w.record()
		w.cut = cut
		w.replies = []reply{
			says("reading", `read {"path":"a"}`, `write {"path":"b"}`), says("may I?", `remove {"path":"a"}`), says("done"),
		}
		// The host runs an attempt once, whoever asks.
		ran := map[string]bool{}
		for name := range map[string]bool{"read": true, "write": true, "remove": true} {
			w.tools[name] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
				w.mu.Lock()
				ran[r.GetDispatchId()+r.GetApiName()] = true
				w.mu.Unlock()
				return gives("result of "+r.GetApiName())(ctx, r, receive)
			}
		}
		// The model answers by what it reads, not by how often it was asked.
		script := w.replies
		w.replies = []reply{func(ctx context.Context, r *Request) (*provider.Completion, error) {
			answers := 0
			for _, m := range list(r.Payload.Get("messages")) {
				if obj(m).Get("role") == "assistant" {
					answers++
				}
			}
			return script[answers](ctx, r)
		}}
		w.start(w.request())
		w.engine()
		var asked *loopv1.ApprovalRequested
		restarted := cut == 0
		w.until("question", func() bool {
			if !restarted && w.changes >= cut {
				restarted = true
				w.mu.Unlock()
				w.engine()
				w.mu.Lock()
			}
			for _, e := range w.events {
				if asked = e.GetApprovalRequested(); asked != nil {
					return true
				}
			}
			return false
		})
		w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{Kind: "approve", ToolMessageId: asked.GetToolMessageIds()[0], ResolutionId: "r1"}}})
		w.until("end", func() bool {
			if !restarted && w.changes >= cut {
				restarted = true
				w.mu.Unlock()
				w.engine()
				w.mu.Lock()
			}
			return slices.ContainsFunc(w.events, func(e *loopv1.TurnEvent) bool { return e.GetFinished() != nil })
		})
		w.finished("done", "done")
		w.equal(len(ran), 3)
		var events []string
		for _, e := range w.events {
			if kind, _, _ := strings.Cut(strings.TrimPrefix(e.GetEventId(), "op/"), ":"); !slices.Contains(events, kind) {
				events = append(events, kind)
			}
		}
		// Nor does the trace lose a step or have one twice.
		return w.rows() + outline(trace()), w.changes, events
	}
	want, changes, events := scenario(t, 0)
	t.Log(changes, events)
	for cut := 1; cut <= changes; cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			got, _, seen := scenario(t, cut)
			if got != want {
				t.Fatalf("got  %s\nwant %s", got, want)
			}
			if !slices.Equal(seen, events) {
				t.Fatalf("got %v want %v", seen, events)
			}
		})
	}
}

func TestSeveralDecisionsAtOnce(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `remove {"path":"a"}`, `remove {"path":"b"}`, `remove {"path":"c"}`), says("done")}
	w.tools["remove"] = gives("removed")
	w.start(w.request())
	w.engine()
	cards := event(w, (*loopv1.TurnEvent).GetApprovalRequested).GetToolMessageIds()
	w.equal(len(cards), 3)
	decide := func(id, card, kind string, size uint32) {
		w.signal(id, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{Kind: kind, ToolMessageId: card, ResolutionId: "r" + id[:1], BatchSize: size}}})
	}
	decide("a1", cards[0], "approve", 2)
	time.Sleep(100 * time.Millisecond)
	w.mu.Lock()
	w.equal(len(w.calls), 0)
	w.mu.Unlock()
	decide("a2", cards[1], "reject_continue", 2)
	w.until("the open card", func() bool {
		n := 0
		for _, e := range w.events {
			if asked := e.GetApprovalRequested(); asked != nil {
				n++
				if n == 2 {
					w.equal(asked.GetToolMessageIds(), cards[2:])
				}
			}
		}
		return n == 2
	})
	w.equal(len(w.requests), 1)
	decide("b1", cards[2], "approve", 0)
	w.finished("done", "done")
	w.equal(len(w.calls), 2)
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +3\ntool: removed\ntool: User reject this tool calling without reason\ntool: removed")
}

// The previous engine hung the next answer on the one that made the calls when
// calls were approved together, and on the first card when none was.
func TestWhereTheAnswerToSeveralDecisionsHangs(t *testing.T) {
	for _, c := range []struct {
		kinds []string
		card  int
	}{{[]string{"approve", "reject_continue"}, -1}, {[]string{"approve", "approve"}, -1}, {[]string{"reject_continue", "reject_continue"}, 1}} {
		t.Run(strings.Join(c.kinds, " "), func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("", `remove {"path":"a"}`, `remove {"path":"b"}`), says("done")}
			w.tools["remove"] = gives("removed")
			w.start(w.request())
			w.engine()
			cards := event(w, (*loopv1.TurnEvent).GetApprovalRequested).GetToolMessageIds()
			w.is(`"server"`, `SELECT intervention -> 'runtimeType' FROM message_plugins WHERE id = $1`, cards[0])
			for i, kind := range slices.Backward(c.kinds) {
				w.signal(fmt.Sprint(i), &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{
					Kind: kind, ToolMessageId: cards[i], ResolutionId: "r", BatchSize: 2,
				}}})
				time.Sleep(50 * time.Millisecond)
			}
			w.finished("done", "done")
			want := "a1"
			if c.card >= 0 {
				want = cards[c.card]
			}
			w.is(strconv.Quote(want), `SELECT to_jsonb(parent_id) FROM messages WHERE content = 'done'`)
			w.is(`"server"`, `SELECT intervention -> 'runtimeType' FROM message_plugins WHERE id = $1`, cards[0])
		})
	}
}

// Most tools have no executor of their own.
func TestACallNamesNoExecutorWhenThereIsNone(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `read {}`), says("done")}
	w.tools["read"] = gives("x")
	r := w.request()
	r.Toolset.Tools[0].Executor = ""
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.is(`false`, `SELECT to_jsonb(tools -> 0 ? 'executor') FROM messages WHERE id = 'a1'`)
}

// Another window decided one call of a batch. The rest of it is open again, and
// does not hold up what was decided.
func TestABatchThatWasGivenUp(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `remove {"path":"a"}`, `remove {"path":"b"}`), says("done")}
	w.tools["remove"] = gives("removed")
	w.start(w.request())
	w.engine()
	cards := event(w, (*loopv1.TurnEvent).GetApprovalRequested).GetToolMessageIds()
	decide := func(id, card, kind string, size uint32) {
		w.signal(id, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Decision{Decision: &loopv1.Decision{Kind: kind, ToolMessageId: card, ResolutionId: "r" + id[:1], BatchSize: size}}})
	}
	decide("a1", cards[0], "reject_continue", 2)
	decide("b1", cards[1], "approve", 0)
	w.until("the first call", func() bool { return len(w.calls) == 1 })
	decide("c1", cards[0], "approve", 0)
	w.finished("done", "done")
	w.equal(w.sent(1), "system: Be brief.\nuser: hi\nassistant:  +2\ntool: removed\ntool: removed")
}

// The request to start a turn was repeated after the turn was over.
func TestALateStartRunsNothing(t *testing.T) {
	for name, change := range map[string]string{
		"ended": `UPDATE agent_operations SET status = 'interrupted'`,
		"ran":   `UPDATE agent_operations SET metadata = '{"loop":{"generation":1,"epoch":3}}'`,
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.exec(change)
			w.start(w.request())
			w.engine()
			w.until("an empty ledger", func() bool {
				view, err := w.ledger("").Inspect(context.Background(), "op")
				return err == nil && view == nil && len(w.shown) > 0
			})
			w.equal(len(w.requests)+len(w.events), 0)
			w.equal(w.kinds(), "left")
		})
	}
}

// An event the host never takes does not hold up the others.
func TestTheHostRefusesAnEvent(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `remove {"path":"a"}`)}
	w.refuses = func(e *loopv1.TurnEvent) error {
		switch {
		case e.GetApprovalRequested() != nil:
			return connect.NewError(connect.CodeUnavailable, errors.New("no mail today"))
		case e.GetParked() != nil:
			return connect.NewError(connect.CodeNotFound, errors.New("gone"))
		}
		return nil
	}
	w.start(w.request())
	w.engine()
	w.until("a waiting turn", func() bool { return len(w.shown) > 0 && w.shown[len(w.shown)-1].Kind == "left" })
	w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
	w.finished("interrupted", "interrupted")
}

// The server closes the cards itself when a user stops on them or nobody
// answered for a day. What it wrote says why.
func TestAStopKeepsWhatTheServerWroteOnTheCards(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `remove {"path":"a"}`, `remove {"path":"b"}`)}
	w.start(w.request())
	w.engine()
	w.until("a waiting turn", func() bool { return len(w.shown) > 0 && w.shown[len(w.shown)-1].Kind == "left" })
	w.exec(`UPDATE messages SET content = 'expired' WHERE id = (SELECT id FROM message_plugins WHERE arguments::jsonb ->> 'path' = 'a')`)
	w.exec(`UPDATE message_plugins SET intervention = intervention || '{"status":"aborted"}' WHERE arguments::jsonb ->> 'path' = 'a'`)
	w.signal("s1", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_Stop{Stop: &loopv1.Stop{}}})
	w.finished("interrupted", "interrupted")
	w.is(`["expired","Tool execution was aborted by user."]`, `SELECT jsonb_agg(m.content ORDER BY p.arguments) FROM messages m JOIN message_plugins p USING (id)`)
	w.is(`["aborted","aborted"]`, `SELECT jsonb_agg(intervention -> 'status') FROM message_plugins`)
}

func TestATurnThatAnswersAnEarlierOne(t *testing.T) {
	w := newWorld(t)
	w.exec(`UPDATE messages SET created_at = now() - interval '1 hour', content = 'may I?', tools = '[{"id":"c1","identifier":"files","apiName":"remove","arguments":"{}","type":"builtin"}]' WHERE id = 'a1'`)
	w.exec(`INSERT INTO messages (id, role, content, user_id, topic_id, parent_id) VALUES ('t1', 'tool', '', 'u', 'tpc', 'a1'), ('a2', 'assistant', '...', 'u', 'tpc', 't1')`)
	w.exec(`INSERT INTO message_plugins (id, user_id, tool_call_id, identifier, api_name, arguments, type, intervention) VALUES ('t1', 'u', 'c1', 'files', 'remove', '{}', 'builtin', '{"status":"pending"}')`)
	r := w.request()
	r.AssistantMessageId = "a2"
	call := `{"id":"c1","identifier":"files","apiName":"remove","arguments":"{}","type":"builtin"}`
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `"updatedAt":1767323045000}]`, `"updatedAt":1767323045000},
		{"id":"a1","role":"assistant","content":"may I?","parentId":"q","createdAt":1767323045001,"updatedAt":1767323045001,"tools":[`+call+`]},
		{"id":"t1","role":"tool","content":"","parentId":"a1","createdAt":1767323045002,"updatedAt":1767323045002,"tool_call_id":"c1","plugin":`+call+`,"pluginIntervention":{"status":"pending"}}]`, 1)
	r.Cause = &loopv1.Cause{ToolMessageId: "t1", OriginTurnId: "op0", Decision: &loopv1.Decision{Kind: "approve", ResolutionId: "r1"}}
	w.replies = []reply{says("done")}
	w.tools["remove"] = gives("removed")
	w.start(r)
	w.engine()
	w.finished("done", "done")
	w.equal(w.sent(0), "system: Be brief.\nuser: hi\nassistant: may I? +1\ntool: removed")
	w.is(`{"c":"removed","s":"approved"}`, `SELECT jsonb_build_object('c', m.content, 's', p.intervention -> 'status') FROM messages m JOIN message_plugins p USING (id) WHERE m.id = 't1'`)
	w.is(`"done"`, `SELECT content FROM messages WHERE id = 'a2'`)
}

func TestLimits(t *testing.T) {
	t.Run("steps", func(t *testing.T) {
		w := newWorld(t)
		w.replies = []reply{says("", `read {}`), says("so far")}
		w.tools["read"] = gives("x")
		r := w.request()
		r.Limits = &loopv1.TurnLimits{MaxSteps: 2}
		w.start(r)
		w.engine()
		w.finished("done", "done")
		w.equal(len(w.requests), 2)
		w.equal(js.IsUndefined(w.requests[1].Payload.Get("tools")), true)
		w.is(`true`, `SELECT force_finish FROM agent_operations`)
	})
	t.Run("cost", func(t *testing.T) {
		w := newWorld(t)
		w.replies = []reply{says("", `read {}`)}
		w.tools["read"] = gives("x")
		r := w.request()
		r.Limits = &loopv1.TurnLimits{MaxCost: 0.4}
		w.start(r)
		w.engine()
		w.finished("done", "cost_limit")
		w.equal(len(w.requests), 2)
	})
}

func TestToolsAreRetriedWhenTheySaySo(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`), says("done")}
	w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		if attempt := obj(obj(must(js.Parse(r.GetRuntimeJson()))).Get("step")).Get("attempt"); attempt == 3.0 {
			return gives("third time")(ctx, r, receive)
		}
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{ErrorJson: `{"kind":"retry","message":"busy"}`}}})
	}
	w.start(w.request())
	w.engine()
	w.finished("done", "done")
	w.equal(len(w.calls), 3)
	w.equal(strings.Contains(w.sent(1), "tool: third time"), true)
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func TestMembersOfAGroup(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`), says("done")}
	w.tools["write"] = func(_ context.Context, _ *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{Reason: "child",
			RequestJson: `{"anchors":[{"id":"m1","toolCallId":"x1","childTurnId":"op_1"},{"id":"m2","toolCallId":"x2","childTurnId":"op_2"}]}`}}})
	}
	w.start(w.request())
	w.engine()
	event(w, (*loopv1.TurnEvent).GetParked)
	w.is(`2`, `SELECT count(*) FROM messages WHERE id IN ('m1', 'm2') AND parent_id = 'a1' AND role = 'tool'`)
	for _, id := range []string{"m2", "m1", "a1/0"} {
		w.signal("r"+id, &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_ToolResult{ToolResult: &loopv1.ToolResult{DispatchId: id, Content: "result of " + id, Success: true}}})
	}
	w.finished("done", "done")
	w.is(`["result of m1","result of m2"]`, `SELECT jsonb_agg(content ORDER BY id) FROM messages WHERE id IN ('m1', 'm2')`)
	w.is(`"result of a1/0"`, `SELECT content FROM messages WHERE role = 'tool' AND id NOT IN ('m1', 'm2')`)
}

// long asks for a turn whose history has to be summarized first.
func (w *world) long(answer reply) *loopv1.StartRequest {
	var messages []string
	w.exec(`DELETE FROM messages`)
	for i := range 24 {
		role := []string{"user", "assistant"}[i%2]
		text := fmt.Sprintf("%d %s", i, strings.Repeat("words and words ", 40))
		w.exec(`INSERT INTO messages (id, role, content, user_id, topic_id, created_at) VALUES ($1, $2, $3, 'u', 'tpc', now() - interval '1 hour' + $4 * interval '1 second')`, fmt.Sprintf("h%02d", i), role, text, i)
		messages = append(messages, fmt.Sprintf(`{"id":"h%02d","role":%q,"content":%q,"createdAt":%d,"updatedAt":%d}`, i, role, text, 1767323000000+i, 1767323000000+i))
	}
	w.exec(`INSERT INTO messages (id, role, content, user_id, topic_id) VALUES ('q', 'user', 'hi', 'u', 'tpc'), ('a1', 'assistant', '...', 'u', 'tpc')`)
	r := w.request()
	r.Context.MaterialsJson = strings.Replace(r.Context.MaterialsJson, `"messages":[`, `"messages":[`+strings.Join(messages, ",")+",", 1)
	r.Route.CardJson = `{"id":"m","providerId":"p","contextWindowTokens":3000}`
	r.Compression = &loopv1.Compression{Enabled: true, SummaryRoute: &loopv1.ModelRoute{Provider: "p", Model: "small", CardJson: `{"contextWindowTokens":100000}`}}
	w.replies = []reply{answer}
	return r
}

func TestLongHistoryIsSummarized(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprint(fails), func(t *testing.T) {
			w := newWorld(t)
			summaries := 0
			answer := func(ctx context.Context, r *Request) (*provider.Completion, error) {
				if r.Summary {
					summaries++
					if fails {
						return nil, &provider.Failure{Type: "ProviderBizError", Message: "no", Detail: js.Obj("errorType", "ProviderBizError")}
					}
					return says("they talked")(ctx, r)
				}
				return says("done")(ctx, r)
			}
			w.start(w.long(answer))
			w.engine()
			w.finished("done", "done")
			if summaries == 0 {
				t.Fatal("no summary was asked for")
			}
			last := w.sent(len(w.requests) - 1)
			w.equal(strings.Contains(last, "they talked"), !fails)
			w.equal(strings.Contains(last, "user: 0 words"), fails)
			if fails {
				w.is(`{"groups":0,"members":0}`, `SELECT jsonb_build_object('groups', (SELECT count(*) FROM message_groups), 'members', (SELECT count(*) FROM messages WHERE message_group_id IS NOT NULL))`)
			} else {
				w.is(`"they talked"`, `SELECT content FROM message_groups`)
				w.is(`true`, `SELECT count(*) > 10 FROM messages WHERE message_group_id IS NOT NULL`)
			}
		})
	}
}

// The empty answer counts towards the summary, but it must not follow itself.
func TestTheAnswerAfterTheFirstSummary(t *testing.T) {
	w := newWorld(t)
	var parents []string
	w.look = func(u Update) {
		if data, ok := u.Data.(object); ok && u.Kind == "stream_start" {
			parents = append(parents, js.AsString(obj(data.Get("assistantMessage")).Get("parentId")))
		}
	}
	w.start(w.long(func(ctx context.Context, r *Request) (*provider.Completion, error) {
		if r.Summary {
			return says("they talked")(ctx, r)
		}
		return says("done")(ctx, r)
	}))
	w.engine()
	w.finished("done", "done")
	w.is(`"they talked"`, `SELECT content FROM message_groups`)
	for _, parent := range parents {
		w.equal(parent != "a1" && parent != "", true)
	}
	w.equal(len(parents) > 0, true)
}

func child(state string) tool {
	return func(_ context.Context, _ *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
		return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Deferred{Deferred: &loopv1.Deferred{Reason: "child", ChildTurnId: "op2", RequestJson: `{"state":` + state + `}`}}})
	}
}

func (w *world) childSays(state string) {
	w.t.Helper()
	w.signal("r", &loopv1.SignalRequest{Kind: &loopv1.SignalRequest_ToolResult{ToolResult: &loopv1.ToolResult{
		DispatchId: "a1/0", Content: "child says", Success: true, StateJson: state, MetadataJson: `{"mergeState":true}`,
	}}})
}

// The result of a child adds to what the row says about it, also when it comes
// before the call said that it waits.
func TestTheResultOfAChildAddsToItsRow(t *testing.T) {
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprint(early), func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{says("", `write {}`), says("done")}
			w.tools["write"] = func(ctx context.Context, r *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
				if early {
					w.childSays(`{"status":"completed"}`)
					time.Sleep(200 * time.Millisecond)
				}
				return child(`{"threadId":"thd","status":"running"}`)(ctx, r, receive)
			}
			w.start(w.request())
			w.engine()
			if !early {
				event(w, (*loopv1.TurnEvent).GetParked)
				w.childSays(`{"status":"completed"}`)
			}
			w.finished("done", "done")
			w.is(`{"threadId":"thd","status":"completed"}`, `SELECT state FROM message_plugins`)
			w.is(`"op2"`, `SELECT metadata #> '{loopAction,childTurnId}' FROM messages WHERE role = 'tool'`)
			w.equal(strings.Count(w.sent(1), "child says"), 1)
		})
	}
}

// A supervisor that handed over says nothing after its members.
func TestAGroupCallThatEndsTheTurn(t *testing.T) {
	w := newWorld(t)
	w.replies = []reply{says("", `write {}`)}
	w.tools["write"] = child(`{"onComplete":"finish"}`)
	w.start(w.request())
	w.engine()
	event(w, (*loopv1.TurnEvent).GetParked)
	w.childSays(`{"status":"completed"}`)
	w.finished("done", "done")
	w.equal(len(w.requests), 1)
}

func TestAChildIsStoppedWhenItsParentGivesUp(t *testing.T) {
	for what, reply1 := range map[string]reply{
		"waits": says("", `remove {}`),
		"runs":  says("", `write {}`),
		"thinks": func(ctx context.Context, _ *Request) (*provider.Completion, error) {
			<-ctx.Done()
			return nil, context.Cause(ctx)
		},
	} {
		t.Run(what, func(t *testing.T) {
			w := newWorld(t)
			w.replies = []reply{reply1}
			w.tools["write"] = func(ctx context.Context, _ *loopv1.ExecuteToolRequest, _ func(*loopv1.ExecuteToolEvent) error) error {
				<-ctx.Done()
				return ctx.Err()
			}
			r := w.request()
			r.Limits = &loopv1.TurnLimits{StopMs: time.Now().Add(700 * time.Millisecond).UnixMilli()}
			w.start(r)
			w.engine()
			f := event(w, (*loopv1.TurnEvent).GetFinished)
			w.equal(f.GetStatus()+" "+f.GetReason(), "interrupted timeout")
			w.is(`{"s":"interrupted","r":"interrupted"}`, `SELECT jsonb_build_object('s', status, 'r', completion_reason) FROM agent_operations WHERE id = 'op'`)
		})
	}
}
