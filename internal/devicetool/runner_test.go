package devicetool

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
	"github.com/lobehub/lobehub-go/internal/engine"
	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/testredis"
)

// world is a device gateway with its devices, and LobeHub Server.
type world struct {
	t      *testing.T
	hub    *device.Hub
	client device.Client
	secret string

	mu      sync.Mutex
	hosted  []*loopv1.ExecuteToolRequest
	host    func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error)
	stuck   bool
	devices enrolled
	token   string
}

func newWorld(t *testing.T) *world {
	t.Helper()
	t.Parallel()
	// The gateway reports late results to LobeHub too.
	lobehub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	t.Cleanup(lobehub.Close)
	secret := func() string { return rand.Text() + rand.Text() }
	config := device.Config{CheckpointRedisURL: testredis.URL(t), DeploymentID: rand.Text(), HostURL: lobehub.URL, ServiceToken: secret(), ReceiptToken: secret(), JWTSecret: secret()}
	hub, err := device.New(config)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	hub.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(func() {
		if err := hub.Close(); err != nil {
			t.Error(err)
		}
		server.Close()
	})
	return &world{t: t, hub: hub, client: device.Client{BaseURL: server.URL, ServiceToken: config.ServiceToken}, secret: config.JWTSecret, devices: enrolled{owner: Enrollment{UserID: "alice"}}}
}

// ExecuteTool is the host.
func (w *world) ExecuteTool(ctx context.Context, request *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
	w.mu.Lock()
	w.hosted = append(w.hosted, request)
	w.mu.Unlock()
	if w.stuck {
		<-ctx.Done()
		return ctx.Err()
	}
	if w.host == nil {
		return connect.NewError(connect.CodeInternal, errors.New("the host is broken"))
	}
	result, err := w.host(request)
	if err != nil {
		return err
	}
	return receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: result}})
}

func (w *world) DeviceToken(context.Context, string, *loopv1.TurnScope, string) (string, string, error) {
	if w.token == "" {
		return "", "", errors.New("no key")
	}
	return w.token, "https://lobehub.test", nil
}

func (w *world) runner() *Runner {
	return New(Config{Gateway: w.client, Devices: w.devices, Host: w, Tokens: w, MCPKey: []byte("key")})
}

// laptop is a connected device.
type laptop struct {
	w  *world
	ws *websocket.Conn
}

type frame struct {
	Type, RequestID, OperationID string
	Timeout                      int64
	Completion                   struct{ ToolCallID string }
	ToolCall                     struct{ APIName, Arguments, Identifier string }
}

func (w *world) connect() *laptop {
	w.t.Helper()
	now := time.Now()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": "urn:lobehub:loop", "aud": "urn:lobehub:loop:device", "sub": "alice", "iat": now.Unix(), "exp": now.Add(time.Minute).Unix(), "deviceId": "laptop",
	}).SignedString([]byte(w.secret))
	if err != nil {
		w.t.Fatal(err)
	}
	ws, _, err := websocket.Dial(w.t.Context(), w.client.BaseURL+"/ws?userId=alice&deviceId=laptop&platform=test", nil)
	if err != nil {
		w.t.Fatal(err)
	}
	ws.SetReadLimit(2 << 20)
	w.t.Cleanup(func() { ws.CloseNow() })
	l := &laptop{w, ws}
	l.send(map[string]any{"type": "auth", "tokenType": "jwt", "token": token})
	l.next("auth_success")
	return l
}

func (l *laptop) send(message any) {
	l.w.t.Helper()
	if err := wsjson.Write(l.w.t.Context(), l.ws, message); err != nil {
		l.w.t.Error(err)
	}
}

func (l *laptop) next(kind string) (f frame) {
	l.w.t.Helper()
	ctx, cancel := context.WithTimeout(l.w.t.Context(), 5*time.Second)
	defer cancel()
	if err := wsjson.Read(ctx, l.ws, &f); err != nil || f.Type != kind {
		l.w.t.Fatalf("waited for %s and got %+v, %v", kind, f, err)
	}
	return f
}

func (l *laptop) answer(id, result string) {
	l.w.t.Helper()
	l.send(map[string]any{"type": "tool_call_response", "requestId": id, "result": json.RawMessage(result)})
}

// request is a call to the laptop.
func request(identifier, api, arguments string, facts ...any) *loopv1.ExecuteToolRequest {
	own := js.Obj("id", "laptop", "workingDirectory", "/work", "timeoutMs", 60_000.0, "sandbox", false, "again", false).Assign(js.Obj(facts...))
	return &loopv1.ExecuteToolRequest{
		TurnId: "op1", DispatchId: "call-1", ToolCallId: "toolu_1", Identifier: identifier, ApiName: api, ArgumentsJson: arguments, Source: "builtin",
		Scope: &loopv1.TurnScope{UserId: "alice", AgentId: "agt", TopicId: "tpc"}, DeadlineMs: time.Now().Add(20 * time.Second).UnixMilli(),
		RuntimeJson: string(js.Stringify(js.Obj("device", own, "step", js.Obj()))),
	}
}

type reply struct {
	events []*loopv1.ExecuteToolEvent
	err    error
}

func (r reply) result() *loopv1.ToolResult {
	if len(r.events) == 0 {
		return nil
	}
	return r.events[len(r.events)-1].GetResult()
}

func (r reply) deferred() *loopv1.Deferred {
	if len(r.events) == 0 {
		return nil
	}
	return r.events[len(r.events)-1].GetDeferred()
}

func (w *world) start(ctx context.Context, request *loopv1.ExecuteToolRequest) <-chan reply {
	done := make(chan reply, 1)
	go func() {
		var out reply
		out.err = w.runner().ExecuteTool(ctx, request, func(event *loopv1.ExecuteToolEvent) error {
			out.events = append(out.events, event)
			return nil
		})
		done <- out
	}()
	return done
}

func (w *world) run(request *loopv1.ExecuteToolRequest) reply {
	return <-w.start(w.t.Context(), request)
}

func (w *world) sent(want uint64) {
	w.t.Helper()
	if got := w.hub.Stats().Dispatches; got != want {
		w.t.Errorf("devices got %d calls, not %d", got, want)
	}
}

// expect checks the text, the success and a part of the error of a result.
func expect(t *testing.T, r reply, content string, success bool, failure string) {
	t.Helper()
	got := r.result()
	if r.err != nil || got == nil || got.GetContent() != content || got.GetSuccess() != success || !strings.Contains(got.GetErrorJson(), failure) {
		t.Fatalf("got %v, %v\nnot %q, %v, %s", got, r.err, content, success, failure)
	}
}

func field(text string, path ...string) any {
	value, _ := js.Parse(text)
	for _, key := range path {
		value = js.AsObject(value).Get(key)
	}
	return value
}

func TestCall(t *testing.T) {
	w := newWorld(t)
	w.token = "run-token"
	l := w.connect()
	done := w.start(t.Context(), request(localSystem, "runCommand", `{"command":"echo \"<hi>\"","cwd":"/etc"}`))
	call := l.next("tool_call_request")
	want := `{"command":"echo \"<hi>\"","cwd":"/work","topicId":"tpc","agentId":"agt","env":{"LOBEHUB_JWT":"run-token","LOBEHUB_SERVER":"https://lobehub.test","LOBEHUB_OPERATION_ID":"op1","LOBEHUB_TOPIC_ID":"tpc","LOBEHUB_AGENT_ID":"agt","LOBEHUB_DEVICE_ID":"laptop"},"sandbox":false}`
	if got, _ := js.Parse(call.ToolCall.Arguments); string(js.Stringify(got)) != want || call.ToolCall.Identifier != localSystem || call.ToolCall.APIName != "runCommand" || call.OperationID != "op1" || call.RequestID != "call-1" {
		t.Errorf("the device got %+v", call)
	}
	if call.Timeout < 15_000 || call.Timeout > 20_000 {
		t.Errorf("the device got %d ms", call.Timeout)
	}
	l.answer(call.RequestID, `{"content":"<hi>","success":true,"state":{"exitCode":0,"stdout":"<hi>"}}`)
	got := <-done
	expect(t, got, "<hi>", true, "")
	if got.events[0].GetAccepted() == nil || len(got.events) != 2 {
		t.Error("the call was not accepted before it ran")
	}
	result := got.result()
	if result.GetStateJson() != `{"exitCode":0,"stdout":"<hi>"}` || result.GetErrorJson() != "" || field(result.GetMetadataJson(), "attempts") != 1.0 || result.GetFinishedAtMs() < result.GetStartedAtMs() {
		t.Error(result)
	}
	w.sent(1)
}

func TestOffline(t *testing.T) {
	w := newWorld(t)
	got := w.run(request(localSystem, "readFile", `{"path":"a"}`))
	expect(t, got, gatewayFailure(503, offlineBody).Get("content").(string), false, `DEVICE_OFFLINE`)
	if field(got.result().GetErrorJson(), "kind") != "stop" {
		t.Error(got.result().GetErrorJson())
	}
	w.sent(0)
}

func TestUnreachable(t *testing.T) {
	w := newWorld(t)
	w.client.BaseURL = "http://127.0.0.1:1"
	expect(t, w.run(request(localSystem, "readFile", `{"path":"a"}`)), unreachable().Get("content").(string), false, `DEVICE_GATEWAY_UNREACHABLE: fetch failed`)
}

// A device that lost its connection answers over the next one.
func TestLostConnection(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	done := w.start(t.Context(), request(localSystem, "readFile", `{"path":"a"}`))
	id := l.next("tool_call_request").RequestID
	l.ws.CloseNow()
	time.Sleep(300 * time.Millisecond)
	w.connect().answer(id, `{"content":"text","success":true}`)
	expect(t, <-done, "text", true, "")
	w.sent(1)
}

// Another worker takes the turn over while the device works.
func TestTakeover(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	ctx, leave := context.WithCancelCause(t.Context())
	first := w.start(ctx, request(localSystem, "writeFile", `{"path":"a","content":"b"}`))
	id := l.next("tool_call_request").RequestID
	leave(errors.New("the worker leaves"))
	if left := <-first; left.err == nil || left.result() != nil {
		t.Fatal(left)
	}
	// The device is in a new session by then, and gets nothing again.
	l.ws.CloseNow()
	l = w.connect()
	second := w.start(t.Context(), request(localSystem, "writeFile", `{"path":"a","content":"b"}`, "again", true))
	time.Sleep(400 * time.Millisecond)
	l.answer(id, `{"content":"written","success":true}`)
	expect(t, <-second, "written", true, "")
	expect(t, w.run(request(localSystem, "writeFile", `{"path":"a","content":"b"}`, "again", true)), "written", true, "")
	w.sent(1)
}

// The first worker died before the call got out.
func TestTakeoverOfAnUnsentCall(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	done := w.start(t.Context(), request(localSystem, "readFile", `{"path":"a"}`, "again", true))
	l.answer(l.next("tool_call_request").RequestID, `{"content":"text","success":true}`)
	expect(t, <-done, "text", true, "")
	w.sent(1)
}

func TestStop(t *testing.T) {
	for name, answers := range map[string]bool{"the device says what it did": true, "the device is silent": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			l := w.connect()
			ctx, stop := context.WithCancelCause(t.Context())
			done := w.start(ctx, request(localSystem, "runCommand", `{"command":"sleep 9"}`))
			id := l.next("tool_call_request").RequestID
			stop(engine.ErrStopped)
			if cancel := l.next("tool_call_cancel"); cancel.RequestID != id {
				t.Error(cancel)
			}
			before := time.Now()
			if answers {
				l.answer(id, `{"content":"half","success":false,"error":"killed"}`)
			}
			got := <-done
			if answers {
				expect(t, got, "half", false, "killed")
			} else {
				expect(t, got, "Tool execution was aborted by user.", false, "")
			}
			if aborted := field(got.result().GetMetadataJson(), "aborted") == true; aborted == answers {
				t.Error(got.result().GetMetadataJson())
			}
			if took := time.Since(before); took > 3*time.Second {
				t.Errorf("took %v, and the engine left", took)
			}
			w.sent(1)
		})
	}
}

// Storing the result takes from the same time as waiting for it.
func TestStopWithALongResult(t *testing.T) {
	w := newWorld(t)
	w.stuck = true
	l := w.connect()
	ctx, stop := context.WithCancelCause(t.Context())
	done := w.start(ctx, request(localSystem, "runCommand", `{"command":"sleep 9"}`, "resultMaxLength", 100.0))
	id := l.next("tool_call_request").RequestID
	stop(engine.ErrStopped)
	l.next("tool_call_cancel")
	before := time.Now()
	time.Sleep(1200 * time.Millisecond)
	l.answer(id, fmt.Sprintf(`{"content":%q,"success":true}`, strings.Repeat("0123456789\n", 200)))
	if got := (<-done).result(); !got.GetSuccess() || !strings.HasPrefix(got.GetContent(), "0123456789\n") {
		t.Error(got)
	}
	if took := time.Since(before); took > 3*time.Second {
		t.Errorf("took %v, and the engine left", took)
	}
	w.sent(1)
}

// An old device may leave out what a new one always sends.
func TestOddReply(t *testing.T) {
	for reply, content := range map[string]string{
		`{"content":{"a":1}}`:                                    `{"a":1}`,
		`{"content":"text","executionTimeMs":"fast"}`:            "text",
		`{"content":null,"success":true}`:                        "",
		`{"content":"text","state":{"completionWatch":"maybe"}}`: "text",
	} {
		t.Run(reply, func(t *testing.T) {
			w := newWorld(t)
			l := w.connect()
			done := w.start(t.Context(), request(localSystem, "readFile", `{"path":"a"}`))
			l.answer(l.next("tool_call_request").RequestID, reply)
			expect(t, <-done, content, true, "")
			w.sent(1)
		})
	}
}

func TestTimeout(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	late := request(localSystem, "readFile", `{"path":"a"}`)
	late.DeadlineMs = time.Now().Add(700 * time.Millisecond).UnixMilli()
	done := w.start(t.Context(), late)
	l.next("tool_call_request")
	got := <-done
	expect(t, got, timedOut(60_000).Get("content").(string), false, `TIMEOUT`)
	if !strings.Contains(got.result().GetContent(), "（60s）") || field(got.result().GetErrorJson(), "kind") != "stop" {
		t.Error(got.result())
	}
	w.sent(1)
}

// Every device gets at least five seconds, as it did from the old gateway.
func TestLeastTime(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	short := request(localSystem, "readFile", `{"path":"a"}`, "timeoutMs", 1000.0)
	short.DeadlineMs = time.Now().Add(time.Second).UnixMilli()
	done := w.start(t.Context(), short)
	id := l.next("tool_call_request").RequestID
	time.Sleep(1300 * time.Millisecond)
	l.answer(id, `{"content":"text","success":true}`)
	expect(t, <-done, "text", true, "")
}

func TestPermission(t *testing.T) {
	w := newWorld(t)
	w.connect()
	w.devices.gone = true
	lost := request(localSystem, "readFile", `{"path":"a"}`)
	workspace := "ws"
	lost.Scope.WorkspaceId = &workspace
	got := w.run(lost)
	expect(t, got, "The workspace device is no longer registered or visible for this run.", false, `"code":"DEVICE_NOT_FOUND"`)
	if field(got.result().GetErrorJson(), "workspaceId") != "ws" {
		t.Error(got.result().GetErrorJson())
	}
	w.devices.gone = false
	visit := request(browser, "navigate", `{"url":"https://a.test"}`)
	visit.Scope.Visitor = &loopv1.Visitor{UserId: "bob"}
	expect(t, w.run(visit), "The tool API lobe-browser:navigate is not available in this shared conversation.", false, "SHARE_GATE_BLOCKED")
	w.sent(0)
}

func TestLongResult(t *testing.T) {
	long := strings.Repeat("0123456789\n", 200)
	for name, host := range map[string]func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error){
		"archived": func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
			return &loopv1.ToolResult{Content: "the start, and where the rest is", Success: true}, nil
		},
		"not archived": func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
			return nil, connect.NewError(connect.CodeInternal, errors.New("no storage"))
		},
		"refused": func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
			return &loopv1.ToolResult{Content: "the archive is closed"}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.host = host
			l := w.connect()
			done := w.start(t.Context(), request(localSystem, "readFile", `{"path":"a"}`, "resultMaxLength", 100.0))
			l.answer(l.next("tool_call_request").RequestID, fmt.Sprintf(`{"content":%q,"success":true,"state":{"a":1}}`, long))
			result := (<-done).result()
			if len(w.hosted) != 1 {
				t.Fatal(w.hosted)
			}
			asked := w.hosted[0]
			if asked.GetIdentifier() != "lobehub-internal" || asked.GetApiName() != "archive_tool_result" || asked.GetDispatchId() == "call-1" || asked.GetToolCallId() != "toolu_1" ||
				field(asked.GetArgumentsJson(), "content") != long || field(asked.GetArgumentsJson(), "apiName") != "readFile" || field(asked.GetArgumentsJson(), "identifier") != localSystem {
				t.Error(asked)
			}
			switch content := result.GetContent(); {
			case name == "archived" && content != "the start, and where the rest is":
				t.Error(content)
			case name != "archived" && (len(content) > 400 || !strings.HasPrefix(content, "0123456789\n") || !strings.Contains(content, "[Showing lines")):
				t.Error(content)
			}
			if !result.GetSuccess() || result.GetStateJson() != `{"a":1}` {
				t.Error(result)
			}
		})
	}
}

// A command goes on after its call, and the run waits for it.
func TestLongCommand(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	done := w.start(t.Context(), request(localSystem, "runCommand", `{"command":"make","description":"Build it"}`))
	call := l.next("tool_call_request")
	l.answer(call.RequestID, `{"content":"started","success":true,"state":{"commandId":"sh_1","completionWatch":true,"running":true}}`)
	parked := (<-done).deferred()
	if parked == nil || parked.GetReason() != "remote" || parked.GetNextCheckMs() < time.Now().UnixMilli() {
		t.Fatal(parked)
	}
	if card := field(parked.GetRequestJson(), "state"); js.AsObject(card).Get("status") != "pending" || field(parked.GetRequestJson(), "state", "asyncShell", "commandId") != "sh_1" ||
		field(parked.GetRequestJson(), "state", "backgroundTask", "description") != "Build it" {
		t.Error(parked.GetRequestJson())
	}
	next := request(localSystem, "runCommand", `{"command":"make","description":"Build it"}`, "again", true)
	next.Continuation = parked.GetContinuation()
	still := w.run(next).deferred()
	if still == nil || still.GetRequestJson() != "" {
		t.Fatal(still)
	}
	l.send(map[string]any{"type": "tool_call_completion", "requestId": call.RequestID, "operationId": "op1", "toolCallId": call.Completion.ToolCallID, "result": json.RawMessage(`{"content":"built","success":true,"executionTimeMs":4200,"state":{"exitCode":0}}`)})
	l.next("tool_call_completion_ack")
	next.Continuation = still.GetContinuation()
	got := w.run(next)
	expect(t, got, "built", true, "")
	if state := got.result().GetStateJson(); field(state, "status") != "completed" || field(state, "backgroundTask", "status") != "completed" || field(got.result().GetMetadataJson(), "executionTime") != 4200.0 {
		t.Error(state, got.result().GetMetadataJson())
	}
	w.sent(1)
}

func TestCommandThatNeverEnds(t *testing.T) {
	w := newWorld(t)
	p := parked{Owner: Enrollment{UserID: "alice"}, Began: time.Now().Add(-31 * time.Minute).UnixMilli(), Card: js.Obj("asyncShell", js.Obj("commandId", "sh_1", "timeoutMs", float64(shellTime)), "status", "pending")}
	late := request(localSystem, "runCommand", `{"command":"make"}`)
	late.Continuation, _ = json.Marshal(p)
	expect(t, w.run(late), "Command did not finish within 30 minutes (shell_id: sh_1). It may still be running on the device — use getCommandOutput to check on it, or killCommand to stop it.", false, `"type":"timeout"`)
	w.sent(0)
}

func TestScreenshot(t *testing.T) {
	const shot = `{"content":"","success":true,"state":{"dataUrl":"data:image/png;base64,iVBORw0KGgo=","width":10}}`
	for name, stores := range map[string]bool{"stored": true, "not stored": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			if stores {
				w.host = func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
					return &loopv1.ToolResult{Success: true, StateJson: `{"fileId":"file_1","url":"https://files.test/1"}`}, nil
				}
			}
			l := w.connect()
			done := w.start(t.Context(), request(browser, "screenshot", `{}`))
			call := l.next("tool_call_request")
			if call.ToolCall.Arguments != `{"__agentId":"agt","__topicId":"tpc"}` {
				t.Error(call.ToolCall.Arguments)
			}
			l.answer(call.RequestID, shot)
			got := <-done
			if len(w.hosted) != 1 || w.hosted[0].GetArgumentsJson() != `{"data":"iVBORw0KGgo=","mimeType":"image/png"}` {
				t.Error(w.hosted)
			}
			content, state := "", field(shot, "state")
			if stores {
				content = "Screenshot captured and stored as file file_1. Cite that id when a tool asks for a fileId."
				state = field(`{"width":10,"images":[{"fileId":"file_1","mediaType":"image/png","url":"https://files.test/1"}],"url":"https://files.test/1"}`)
			}
			expect(t, got, content, true, "")
			if got.result().GetStateJson() != string(js.Stringify(state)) {
				t.Error(got.result().GetStateJson())
			}
		})
	}
}

func TestMCP(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	run := request("tools", "run", `{"secret":1}`)
	run.Source = "mcp"
	done := w.start(t.Context(), run)
	call := l.next("tool_call_request")
	ticket := call.ToolCall.Arguments
	mac := hmac.New(sha256.New, []byte("key"))
	fmt.Fprintf(mac, `["lobehub.loop.v1.device-mcp","op1","call-1","call-1","laptop",%d]`, run.GetDeadlineMs())
	if call.ToolCall.Identifier != "lobe-device-mcp" || call.ToolCall.APIName != "execute" ||
		ticket != fmt.Sprintf(`{"actionId":"call-1","dispatchId":"call-1","expiresAtMs":%d,"proof":"%s"}`, run.GetDeadlineMs(), hex.EncodeToString(mac.Sum(nil))) {
		t.Errorf("%+v", call)
	}
	// A slow server is answered for by a later message.
	l.answer(call.RequestID, `{"content":"","success":true,"state":{"completionWatch":true}}`)
	time.Sleep(300 * time.Millisecond)
	l.send(map[string]any{"type": "tool_call_completion", "requestId": call.RequestID, "operationId": "op1", "toolCallId": call.Completion.ToolCallID, "result": json.RawMessage(`{"content":"found","success":true}`)})
	expect(t, <-done, "found", true, "")

	// The host looks for another device when this one is gone.
	w.host = func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
		return &loopv1.ToolResult{Content: "from the host", Success: true}, nil
	}
	l.ws.CloseNow()
	time.Sleep(200 * time.Millisecond)
	run.DispatchId = "call-2"
	expect(t, w.run(run), "from the host", true, "")
	if w.hosted[0] != run {
		t.Error(w.hosted)
	}
	// After that a returned device must not get it.
	w.connect()
	again := request("tools", "run", `{"secret":1}`, "again", true)
	again.Source, again.DispatchId = "mcp", "call-2"
	expect(t, w.run(again), "from the host", true, "")
	w.sent(1)
}

func TestHostCalls(t *testing.T) {
	w := newWorld(t)
	w.connect()
	w.host = func(*loopv1.ExecuteToolRequest) (*loopv1.ToolResult, error) {
		return &loopv1.ToolResult{Content: "from the host", Success: true}, nil
	}
	for _, one := range []*loopv1.ExecuteToolRequest{
		request(localSystem, "runCommand", `{"command":"deploy","credentialKey":"aws"}`),
		request("lobe-skills", "execScript", `{}`),
		request("lobe-remote-device", "listOnlineDevices", `{}`),
	} {
		w.hosted = nil
		got := w.run(one)
		expect(t, got, "from the host", true, "")
		if len(got.events) != 1 || len(w.hosted) != 1 || w.hosted[0] != one {
			t.Error(got.events, w.hosted)
		}
	}
	open := request(localSystem, "runCommand", `{"command":"ls"}`)
	open.RuntimeJson = `{"device":{"id":"laptop"}}`
	if got := w.run(open); connect.CodeOf(got.err) != connect.CodeFailedPrecondition || len(got.events) != 0 {
		t.Error("a command ran though nobody knows whether it needs a sandbox", got)
	}
	w.sent(0)
}

func TestLongArguments(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	expect(t, w.run(request(localSystem, "writeFile", string(js.Stringify(js.Obj("path", "a", "content", strings.Repeat("x", 1<<20)))))), gatewayFailure(413, "").Get("content").(string), false, "DEVICE_GATEWAY_REJECTED (HTTP 413)")
	w.sent(0)
	done := w.start(t.Context(), request(localSystem, "writeFile", string(js.Stringify(js.Obj("path", "a", "content", strings.Repeat("\"x\"\n", 100_000))))))
	call := l.next("tool_call_request")
	l.answer(call.RequestID, `{"content":"written","success":true}`)
	expect(t, <-done, "written", true, "")
}

// shaky is a gateway whose replies get lost.
type shaky struct {
	Gateway
	dispatched, probed int
}

func (g *shaky) Dispatch(ctx context.Context, request device.Request) (device.Result, error) {
	g.dispatched++
	if result, err := g.Gateway.Dispatch(ctx, request); err != nil {
		return result, err
	}
	return device.Result{Status: "unknown"}, errors.New("connection reset")
}

func (g *shaky) Probe(ctx context.Context, request device.Request) (device.Result, error) {
	if g.probed++; g.probed < 3 {
		return device.Result{Status: "unknown"}, errors.New("connection reset")
	}
	return g.Gateway.Probe(ctx, request)
}

func TestLostReply(t *testing.T) {
	w := newWorld(t)
	l := w.connect()
	gateway := &shaky{Gateway: w.client}
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		var call frame
		if err := wsjson.Read(t.Context(), l.ws, &call); err != nil {
			t.Error(err)
			return
		}
		l.answer(call.RequestID, `{"content":"written","success":true}`)
	}()
	var got reply
	got.err = New(Config{Gateway: gateway, Devices: w.devices, Host: w}).ExecuteTool(t.Context(), request(localSystem, "writeFile", `{"path":"a","content":"b"}`), func(event *loopv1.ExecuteToolEvent) error {
		got.events = append(got.events, event)
		return nil
	})
	<-answered
	expect(t, got, "written", true, "")
	if gateway.dispatched != 1 || gateway.probed != 3 {
		t.Errorf("sent %d times and asked %d times", gateway.dispatched, gateway.probed)
	}
}
