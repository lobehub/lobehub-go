// Package devicetool runs the calls of device tools. It gives a device the same
// calls, and the model the same results, as the TypeScript engine did.
package devicetool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
	"github.com/lobehub/lobehub-go/internal/engine"
	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/rules"
)

const (
	// leastTime is the shortest time a device gets, in milliseconds.
	leastTime = 5000
	// connectTime is how long a gateway may be out of reach.
	connectTime = 5 * time.Second
	// stopTime is how long a stopped call may take to get and store what the
	// device did. The engine waits a little longer.
	stopTime = 2500 * time.Millisecond
	// hostTime bounds a call to LobeHub that belongs to a finished one.
	hostTime = 30 * time.Second

	leastWait, mostWait = 250 * time.Millisecond, 2 * time.Second
	// mostCheck is the longest time between two looks at a parked command.
	mostCheck = 30 * time.Second

	defaultLimit = 25000
	// mostArguments leaves room for the rest of the 1 MiB message that the
	// gateway takes.
	mostArguments = 1<<20 - 16<<10

	internal = "lobehub-internal"
)

// Enrollment is who a device is enrolled for. WorkspaceID is empty for a
// personal device.
type Enrollment struct{ UserID, WorkspaceID string }

// Devices knows which devices a run may use now.
type Devices interface {
	Device(ctx context.Context, scope *loopv1.TurnScope, id string) (Enrollment, bool, error)
}

// Gateway reaches connected devices. A device.Client is one.
type Gateway interface {
	Lookup(ctx context.Context, target device.Target) (device.Info, error)
	Dispatch(ctx context.Context, request device.Request) (device.Result, error)
	Probe(ctx context.Context, request device.Request) (device.Result, error)
	Cancel(ctx context.Context, request device.Request) (device.Result, error)
}

// Host is LobeHub Server. It runs what needs its files and credentials.
type Host interface {
	ExecuteTool(ctx context.Context, request *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error
}

// Tokens signs `lh` commands on a device in as the run they belong to.
type Tokens interface {
	DeviceToken(ctx context.Context, turn string, scope *loopv1.TurnScope, device string) (token, server string, err error)
}

type Config struct {
	Gateway Gateway
	Devices Devices
	Host    Host
	// Tokens may be nil: `lh` then uses the sign-in of the device.
	Tokens Tokens
	// MCPKey signs the calls of MCP servers on a device. The host runs them
	// when it is empty.
	MCPKey []byte
}

type Runner struct{ Config }

var _ engine.Tools = (*Runner)(nil)

func New(config Config) *Runner { return &Runner{config} }

// call is one attempt to run a tool.
type call struct {
	*Runner
	facts
	request *loopv1.ExecuteToolRequest
	began   time.Time
	// until ends the attempt, and allowed is the time it had from the start.
	until   time.Time
	allowed float64
	// left is when the engine stops waiting for a stopped call.
	left time.Time
}

func thrown(name, message string) rules.Exception {
	return rules.Exception{Fields: js.Obj("name", name, "message", message)}
}

func (r *Runner) read(request *loopv1.ExecuteToolRequest) (*call, error) {
	parse := func(name, text string) (*js.Object, error) {
		if text == "" {
			return nil, nil
		}
		value, err := js.Parse(text)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return js.AsObject(value), nil
	}
	runtime, err := parse("runtime", request.GetRuntimeJson())
	if err != nil {
		return nil, err
	}
	manifest, err := parse("manifest", request.GetManifestJson())
	if err != nil {
		return nil, err
	}
	c := &call{Runner: r, request: request, began: time.Now(), facts: facts{
		turn: request.GetTurnId(), dispatch: request.GetDispatchId(), identifier: request.GetIdentifier(), api: request.GetApiName(),
		scope: request.GetScope(), device: js.AsObject(runtime.Get("device")), step: js.AsObject(runtime.Get("step")), manifest: manifest,
	}}
	c.id, c.directory = js.AsString(c.device.Get("id")), js.AsString(c.device.Get("workingDirectory"))
	if c.args, _ = js.Parse(request.GetArgumentsJson()); !js.Truthy(c.args) || js.IsUndefined(c.args) {
		c.args = js.Obj()
	}
	c.allowed, _ = c.device.Get("timeoutMs").(float64)
	c.until = time.UnixMilli(request.GetDeadlineMs())
	if c.allowed > 0 {
		c.until = c.until.Add(time.Duration(max(0, leastTime-c.allowed)) * time.Millisecond)
	}
	return c, nil
}

// ours reports whether the call is one for Go. The others need files or
// credentials that only the host has.
func (c *call) ours() bool {
	switch {
	case c.runs():
		return !js.AsObject(c.args).Has("credentialKey")
	case builtins[c.identifier] != nil:
		return true
	}
	return len(c.MCPKey) > 0 && c.id != "" && c.request.GetSource() != "builtin"
}

// errUnsent sends an MCP call to the host, because no device got it. The host
// looks for another device that can reach the server.
var errUnsent = errors.New("no device got the call")

func (r *Runner) ExecuteTool(ctx context.Context, request *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error {
	c, err := r.read(request)
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	if !c.ours() {
		return r.Host.ExecuteTool(ctx, request, receive)
	}
	if _, ok := c.command(); ok && c.id != "" && !c.device.Has("sandbox") {
		// The owner may have asked for a sandbox. Do not run without one
		// because the host forgot to say so.
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("the host did not say whether this run is sandboxed"))
	}
	if err := receive(&loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Accepted{Accepted: &loopv1.Accepted{}}}); err != nil {
		return err
	}
	event, err := c.execute(ctx)
	if errors.Is(err, errUnsent) {
		return r.Host.ExecuteTool(ctx, request, receive)
	}
	if err != nil {
		return err
	}
	return receive(event)
}

func (c *call) execute(ctx context.Context) (*loopv1.ExecuteToolEvent, error) {
	if len(c.request.GetContinuation()) > 0 {
		return c.goOn(ctx)
	}
	if result := c.answer(c.request.GetArgumentsJson()); result != nil {
		return c.settled(ctx, result), nil
	}
	owner, ok, err := c.Devices.Device(ctx, c.scope, c.id)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("look up the device: %w", err))
	}
	if !ok {
		workspace := c.scope.GetWorkspaceId()
		if c.device.Get("scope") == "personal" {
			workspace = ""
		}
		result := gone(c.id, workspace)
		if !c.mcp() {
			result = withoutReplay(result)
		}
		return c.settled(ctx, result), nil
	}
	answer, err := c.ask(ctx, owner)
	if errors.Is(err, engine.ErrStopped) {
		return c.event(js.Obj("content", abortedText, "success", false), js.Obj("aborted", true)), nil
	}
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		// The call was stopped, but its result still wants to be stored.
		var cancel context.CancelFunc
		ctx, cancel = c.afterStop(ctx)
		defer cancel()
	}
	result := c.finished(ctx, answer, owner)
	if shell := watchedShell(js.AsObject(result.Get("state"))); shell != "" && c.runs() && c.scope.GetAgentId() != "" && c.scope.GetTopicId() != "" {
		return c.park(shell, js.AsObject(result.Get("state")), owner), nil
	}
	return c.settled(ctx, result), nil
}

// name identifies the call at the gateway. The tool call ID of the model is no
// part of it, since a provider may use one twice.
func (c *call) name(owner Enrollment) device.Request {
	return device.Request{
		Target:      device.Target{UserID: owner.UserID, WorkspaceID: owner.WorkspaceID, DeviceID: c.id},
		OperationID: c.turn, ToolCallID: c.dispatch, ActionID: c.dispatch, DispatchID: c.dispatch,
	}
}

func refusedAs(err error, reasons ...string) bool {
	var refused *device.Refusal
	return errors.As(err, &refused) && slices.Contains(reasons, refused.Reason)
}

// ask has the device run the call and returns its answer, or a result that says
// why there is none. The device never gets a call twice: once it may have it,
// the gateway is only asked what became of it.
func (c *call) ask(ctx context.Context, owner Enrollment) (*js.Object, error) {
	name := c.name(owner)
	sent := c.device.Get("again") == true
	patience := time.Now().Add(connectTime)
	var lost error
	for wait := leastWait; ; wait = min(wait*3/2, mostWait) {
		late := !time.Now().Before(c.until)
		switch {
		case ctx.Err() != nil:
			return c.stopped(ctx, name, sent)
		case late && sent:
			return timedOut(c.allowed), nil
		case !sent && c.mcp() && (late || lost != nil && time.Now().After(patience)):
			return nil, errUnsent
		case !sent && lost != nil && (late || time.Now().After(patience)):
			return unreachable(), nil
		case late:
			return gatewayFailure(503, offlineBody), nil
		}
		limited, cancel := context.WithDeadline(ctx, c.until)
		result, err := c.once(limited, name, &sent)
		cancel()
		if result != nil {
			return result, nil
		}
		if errors.Is(err, errUnsent) {
			return nil, err
		}
		lost = err
		select {
		case <-ctx.Done():
		case <-time.After(min(wait, time.Until(c.until))):
		}
	}
}

// once takes the next step towards an answer. Without one it returns nil. An
// error is one of the gateway.
func (c *call) once(ctx context.Context, name device.Request, sent *bool) (*js.Object, error) {
	if *sent {
		result, err := c.Gateway.Probe(ctx, name)
		if !refusedAs(err, device.NeverSent) {
			return c.answered(result), err
		}
		*sent = false
		if c.mcp() {
			// Whoever made the call before may have sent it to the host.
			return nil, errUnsent
		}
	}
	info, err := c.Gateway.Lookup(ctx, name.Target)
	if err != nil {
		return nil, err
	}
	if !info.Online && c.mcp() {
		return nil, errUnsent
	}
	if !info.Online {
		return gatewayFailure(503, offlineBody), nil
	}
	what := c.deviceCall(ctx)
	request := name
	request.Authority, request.RouteVersion, request.SessionEpoch = info.Authority, info.RouteVersion, info.SessionEpoch
	request.Identifier, request.ToolName, request.Arguments = what.identifier, what.api, js.Stringify(what.arguments)
	request.DeadlineMS = c.until.UnixMilli()
	if wire, err := json.Marshal(request.Arguments); err != nil || len(wire) > mostArguments {
		return gatewayFailure(413, ""), nil
	}
	*sent = true
	result, err := c.Gateway.Dispatch(ctx, request)
	switch {
	case refusedAs(err, device.StaleSession, device.StaleRoute):
		*sent = false
		return nil, nil
	case refusedAs(err, device.Invalid, "invalid_dispatch", "invalid_target"):
		return gatewayFailure(400, err.Error()), nil
	case err == nil && result.Status == "offline" && c.mcp():
		return nil, errUnsent
	case err == nil && result.Status == "offline":
		return gatewayFailure(503, offlineBody), nil
	}
	return c.answered(result), err
}

// answered is what the device replied, or nil when it did not yet. A reply that
// promises another one is also a reply, except from an MCP server.
func (c *call) answered(result device.Result) *js.Object {
	if result.Status != "completed" && (result.Status != "pending" || c.mcp()) || len(result.Result) == 0 {
		return nil
	}
	body, err := js.Parse(string(result.Result))
	if err != nil || js.AsObject(body) == nil {
		return nil
	}
	return normalized(js.AsObject(body))
}

// afterStop is the context for what a stopped call still has to do.
func (c *call) afterStop(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.left.IsZero() {
		c.left = time.Now().Add(stopTime)
	}
	return context.WithDeadline(context.WithoutCancel(ctx), c.left)
}

// stopped ends a call whose context is over. Only a stop of the user ends it on
// the device too, and what the device did meanwhile still counts.
func (c *call) stopped(ctx context.Context, name device.Request, sent bool) (*js.Object, error) {
	if !errors.Is(context.Cause(ctx), engine.ErrStopped) {
		return nil, ctx.Err()
	}
	if !sent {
		return nil, engine.ErrStopped
	}
	ctx, cancel := c.afterStop(ctx)
	defer cancel()
	result, err := c.Gateway.Cancel(ctx, name)
	for {
		if result.Status == "completed" && err == nil {
			if answer := c.answered(result); answer != nil {
				return answer, nil
			}
		}
		if refusedAs(err, device.NeverSent) {
			return nil, engine.ErrStopped
		}
		select {
		case <-ctx.Done():
			return nil, engine.ErrStopped
		case <-time.After(leastWait):
		}
		result, err = c.Gateway.Probe(ctx, name)
	}
}

// finished turns the answer of the device into the result of the tool.
func (c *call) finished(ctx context.Context, answer *js.Object, owner Enrollment) *js.Object {
	switch {
	case c.mcp():
		if js.Truthy(answer.Get("success")) {
			answer = answer.Without("error")
			switch state := answer.Get("state").(type) {
			case *js.Object, []any:
				// Go cannot serve the app of an MCP server.
				answer.Set("state", spread(state).Without("mcpApp"))
			default:
				if !js.Truthy(state) {
					answer.Delete("state")
				}
			}
			return answer
		}
		message := js.Or(answer.Get("error"), answer.Get("content"))
		return withoutReplay(js.Obj("content", answer.Get("content"), "error", js.Obj("code", "MCP_DEVICE_EXECUTION_ERROR", "message", message), "success", false))
	case c.identifier == browser && c.api == "screenshot":
		answer = c.storeScreenshot(ctx, answer)
	case c.identifier == localSystem:
		answer = c.knownFiles().collect(answer, c.id, c.scans())
		if command, ok := c.command(); ok {
			host := js.Obj("deviceId", c.id, "kind", "device", "workspaceId", present(owner.WorkspaceID))
			answer = answer.With("state", withTask(answer.Get("state"), command, js.AsObject(c.args).Get("description"), host, millis(time.Now())))
		}
	}
	return withoutReplay(answer)
}

// scans reports whether the device was asked for the files of a directory.
func (c *call) scans() bool {
	_, scans := c.localArguments(signIn{})
	return scans
}

func millis(at time.Time) float64 { return float64(at.UnixMilli()) }

// storeScreenshot puts a picture into the user's files, so that a model can see
// it and the database does not hold it. Without storage it stays as it is.
func (c *call) storeScreenshot(ctx context.Context, answer *js.Object) *js.Object {
	state := js.AsObject(answer.Get("state"))
	mediaType, data := image(js.AsString(state.Get("dataUrl")))
	if mediaType == "" || answer.Get("success") == false {
		return answer
	}
	stored := c.onHost(ctx, "save_generated_image", js.Obj("data", data, "mimeType", mediaType))
	file, err := js.Parse(stored.GetStateJson())
	id := js.AsString(js.AsObject(file).Get("fileId"))
	if !stored.GetSuccess() || err != nil || id == "" {
		return answer
	}
	url := js.AsObject(file).Get("url")
	return answer.With(
		"content", "Screenshot captured and stored as file "+id+". Cite that id when a tool asks for a fileId.",
		"state", state.Without("dataUrl").Set("images", []any{js.Obj("fileId", id, "mediaType", mediaType, "url", url)}).Set("url", url),
	)
}

// onHost runs an internal call of LobeHub Server and returns nil when it fails.
func (c *call) onHost(ctx context.Context, api string, args *js.Object) (result *loopv1.ToolResult) {
	ctx, cancel := context.WithTimeout(ctx, hostTime)
	defer cancel()
	request := proto.CloneOf(c.request)
	request.DispatchId += "/" + api
	request.Identifier, request.ApiName, request.ArgumentsJson = internal, api, string(js.Stringify(args))
	request.ManifestJson, request.Source, request.AnswerJson, request.Continuation = "", "builtin", "", nil
	request.DeadlineMs = time.Now().Add(hostTime).UnixMilli()
	receive := func(event *loopv1.ExecuteToolEvent) error {
		if event.GetResult() != nil {
			result = event.GetResult()
		}
		return nil
	}
	for wait := leastWait; ; wait *= 2 {
		err := c.Host.ExecuteTool(ctx, request, receive)
		// The same request may be sent again while no server took it.
		if err == nil || connect.CodeOf(err) != connect.CodeUnavailable || wait > mostWait {
			return result
		}
		select {
		case <-ctx.Done():
			return result
		case <-time.After(wait):
		}
	}
}

func (c *call) limit() int {
	if limit, _ := c.device.Get("resultMaxLength").(float64); limit > 0 {
		return int(limit)
	}
	return defaultLimit
}

// fit keeps the text of a result within the limit of the run. The model can
// read the rest where the host archived it.
func (c *call) fit(ctx context.Context, content string) string {
	if js.Units(content) <= c.limit() {
		return content
	}
	if archived := c.onHost(ctx, "archive_tool_result", js.Obj("apiName", c.api, "content", content, "identifier", c.identifier)); archived.GetSuccess() && archived.GetContent() != "" {
		return archived.GetContent()
	}
	return rules.TruncateToolResult(content, c.limit())
}

// settled is the event of a result as the model and the database get it.
func (c *call) settled(ctx context.Context, result *js.Object) *loopv1.ExecuteToolEvent {
	if !js.Truthy(result.Get("success")) {
		result = rules.SettleFailedTool(result)
	}
	return c.event(result.With("content", c.fit(ctx, js.AsString(result.Get("content")))), js.Obj())
}

func (c *call) event(result, metadata *js.Object) *loopv1.ExecuteToolEvent {
	now := time.Now()
	text := func(key string) string {
		if value := result.Get(key); !js.IsUndefined(value) {
			return string(js.Stringify(value))
		}
		return ""
	}
	took := js.Coalesce(result.Get("executionTime"), float64(now.Sub(c.began).Milliseconds()))
	return &loopv1.ExecuteToolEvent{Kind: &loopv1.ExecuteToolEvent_Result{Result: &loopv1.ToolResult{
		DispatchId: c.dispatch, Content: js.AsString(result.Get("content")), StateJson: text("state"), ErrorJson: text("error"),
		Success: js.Truthy(result.Get("success")), StartedAtMs: c.began.UnixMilli(), FinishedAtMs: now.UnixMilli(),
		MetadataJson: string(js.Stringify(metadata.Set("attempts", 1.0).Set("executionTime", took))),
	}}}
}
