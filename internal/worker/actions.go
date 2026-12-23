package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
	"github.com/lobehub/lobehub-go/internal/loop"
)

func (t *turn) definition(name string) *v1.ToolDefinition {
	for _, def := range t.input.Plan.Tools {
		if def.Name == name {
			return def
		}
	}
	return nil
}

func (t *turn) definitions() map[string]*v1.ToolDefinition {
	defs := make(map[string]*v1.ToolDefinition, len(t.input.Plan.Tools))
	for _, def := range t.input.Plan.Tools {
		defs[def.Name] = def
	}
	return defs
}

// A person has as long to decide as in the legacy runtime. The time a tool may
// run is separate and starts when the host grants it.
const approvalWindow = 24 * time.Hour

// changedContent answers a call that was approved but can no longer run.
const changedContent = "The tool's definition, target or permission changed before this call ran, so it was not executed. Call the tool again if it is still available and needed."

const unreadableContent = "The tool call arguments must be one JSON object, so the tool was not invoked. Resend the call with corrected arguments."

const unreachableContent = "The device gateway could not be reached, so the call was not sent to the device and nothing ran. Try again later or continue without the device."

// offered returns the definitions the model chose from. A setting can change
// while it answers, and each call has to name what the model actually saw.
func (t *turn) offered() map[string]*v1.ToolDefinition {
	if t.shown == nil {
		return t.definitions()
	}
	defs := make(map[string]*v1.ToolDefinition, len(t.shown))
	for _, def := range t.shown {
		defs[def.Name] = def
	}
	return defs
}

func (t *turn) register(ctx context.Context, run *v1.RunRecord) error {
	j := t.j
	defs := t.offered()
	calls := run.Response.ToolCalls
	if err := loop.Validate(calls); err != nil {
		return invalid("invalid tool group")
	}
	batch := &v1.RegisterRequest{TurnId: j.Turn, Epoch: j.Epoch, Versions: t.input.Plan.Versions, RegistrationId: "tools-" + run.AttemptId}
	ids := make([]string, len(calls))
	for i, call := range calls {
		// An unknown tool is registered without a target or version. The host
		// answers it in place of a result.
		def := defs[call.Name]
		if def != nil && !t.permittedDeviceOwner(def, def.DeviceOwnerId) {
			return invalid("invalid workspace device authority")
		}
		key := fingerprint([]byte(fmt.Sprintf("%s/%s/%d", j.Turn, run.AttemptId, i)))
		ids[i] = "act_" + key
		batch.Proposals = append(batch.Proposals, &v1.Proposal{ActionId: ids[i], OriginTurn: j.Turn, OwnerTurn: j.Turn, Call: call, ArgsDigest: sum([]byte(call.ArgumentsJson)), Target: def.GetTarget(), DeviceOwnerId: def.GetDeviceOwnerId(), DispatchId: "dispatch_" + key, DefinitionVersion: def.GetVersion(), DeadlineMs: run.FinishedAtMs + approvalWindow.Milliseconds(), IterationNo: run.IterationNo, AttemptId: run.AttemptId})
	}
	if len(batch.Proposals) > 0 {
		registered, err := t.registerGroup(ctx, batch, run)
		if err != nil {
			return err
		}
		if len(registered) != len(batch.Proposals) {
			return errors.New("host did not confirm the group")
		}
		for i, a := range registered {
			p := batch.Proposals[i]
			def := defs[p.Call.Name]
			if !proto.Equal(a.GetProposal(), p) || a.Version == 0 || a.Status != "rejected" && (def == nil || a.Executor != def.Executor) {
				return invalid("registered action mismatch")
			}
		}
		for _, a := range registered {
			t.action(a)
			t.view.action(ctx, t.pub, j, a)
		}
	}
	run.ActionIds = ids
	return t.checkpoint(running)
}

func (t *turn) actionsStep(ctx context.Context) error {
	if n := len(t.state.Runs); n > 0 && len(t.state.Runs[n-1].Response.GetToolCalls()) == 0 {
		if err := t.savePrevious(ctx); err != nil {
			return err
		}
	}
	if err := t.waitTools(ctx); err != nil {
		return err
	}
	if t.state.NextIntent == "stopped" || t.state.NextIntent == "action_rejected" {
		return nil
	}
	d := t.state
	var run *v1.RunRecord
	if n := len(d.Runs); n > 0 {
		run = d.Runs[n-1]
		if len(run.Response.GetToolCalls()) > 0 && len(run.ActionIds) == 0 {
			// The step and time limits let the tools of this step finish. A spent
			// token budget offers no new approval and reserves no action.
			if reason := t.limit(); reason == "budget" {
				d.NextIntent = reason
				return nil
			}
			if len(run.Response.ToolCalls) > loop.ToolCallBurstLimit {
				d.NextIntent = "tool_call_repeat_limit"
				return nil
			}
			if err := t.register(ctx, run); err != nil {
				if definitive(connect.CodeOf(err)) {
					d.NextIntent = "invalid_tool"
					return nil
				}
				return err
			}
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if t.store.target(t.j) > t.j.Seen || t.nextRenewal() <= 0 {
			if err := t.sync(ctx); err != nil {
				return err
			}
		}
		if d.NextIntent == "stopped" || d.NextIntent == "action_rejected" {
			return nil
		}
		if reason := t.limit(); reason == "budget" {
			d.NextIntent = reason
			return nil
		}
		batch, err := loop.Batch(t.input.Recovery.Actions, t.definitions(), time.Now().UnixMilli(), t.input.Plan.Budget.MaxParallel)
		if errors.Is(err, loop.ErrDependency) {
			d.NextIntent = "dependency_failed"
			return nil
		}
		if err != nil {
			d.NextIntent = "invalid_tool"
			return nil
		}
		if len(batch) == 0 {
			break
		}
		if err = t.invokeBatch(ctx, batch); err != nil {
			if !definitive(connect.CodeOf(err)) {
				return err
			}
			d.NextIntent = "action_rejected"
			return nil
		}
	}
	return t.collect(run)
}

// A turn keeps working while a person decides. Two kinds wait: sub-agents (a
// pending child call, and any pending call inside a child, whose answer is
// returned to the parent as soon as it ends) and the run of a share visitor,
// who has no later turn in which a decision could take effect.
func (t *turn) awaitsApproval(a *v1.Action) bool {
	if a.Status != "pending" || !a.WaitInTurn || t.overtime() {
		return false
	}
	return t.j.Scope == "visitor" || t.input.Plan.Budget.GetParentTurn() != "" || a.Executor != "device" && a.Executor != "browser"
}

// Collect in provider order, even when concurrent calls return in reverse.
// First report a pending placeholder at most once per provider call. Later
// evidence is a separate notification bound to its action and version.
func (t *turn) collect(run *v1.RunRecord) error {
	d := t.state
	var wait []string
	var until int64
	actions := t.input.Recovery.Actions
	byID := make(map[string]*v1.Action, len(actions))
	for _, a := range actions {
		p := a.Proposal
		byID[p.ActionId] = a
		if (a.Status == "claimed" && !loop.BackgroundChild(a)) || a.Status == "approved" || t.awaitsApproval(a) {
			wait = append(wait, p.ActionId)
			limit := p.DeadlineMs
			if a.Status == "claimed" {
				limit = t.executionLimit(a)
			}
			if until == 0 || limit < until {
				until = limit
			}
		}
	}
	if len(wait) > 0 {
		// Past the time limit a running call still ends by its own limit.
		if end := t.input.Plan.Budget.DeadlineMs; end > 0 && !t.overtime() {
			until = min(until, end)
		}
		return t.park(wait, until)
	}
	var inputs []*v1.ModelMessage
	var group []*v1.Action
	reported := map[string]bool{}
	if run != nil && len(run.ActionIds) > 0 {
		// A receipt can arrive between collecting the first tool response
		// and dispatching the next model. Preserve that response and append
		// an update, never a second result for the same provider tool ID.
		answered := map[string]bool{}
		for _, m := range d.Pending {
			if m.Role == "tool" && m.ParentId == run.AttemptId {
				answered[m.ToolCallId] = true
			}
		}
		if len(run.ActionIds) != len(run.Response.GetToolCalls()) {
			return invalid("invalid group recovery")
		}
		for i, id := range run.ActionIds {
			a := byID[id]
			if a == nil {
				return invalid("missing action")
			}
			call := run.Response.ToolCalls[i]
			if answered[call.Id] {
				continue
			}
			p := a.Proposal
			msgID := fmt.Sprintf("%s/%d", id, a.Version)
			if p.AttemptId != run.AttemptId || p.Call.Id != call.Id {
				msgID = fmt.Sprintf("%s/reuse-%s-%d", id, run.AttemptId, i)
			} else {
				reported[id] = true
			}
			m := &v1.ModelMessage{Role: "tool", Id: msgID, ParentId: run.AttemptId, ToolCallId: call.Id, Name: call.Name}
			m.Content, m.Parts = actionOutput(a)
			inputs = append(inputs, m)
			group = append(group, a)
			if p.AttemptId == run.AttemptId && p.Call.Id == call.Id {
				t.traceTool(a, m)
			}
		}
	}
	for _, a := range actions {
		p := a.Proposal
		if reported[p.ActionId] || t.delivered[p.ActionId] >= a.Version {
			continue
		}
		inputs = append(inputs, t.actionNotification(a))
	}
	// Preserve provider tool adjacency. A late update is always after the
	// matching result, even if the next request has not started streaming.
	if len(group) == 0 {
		d.Pending = append(d.Pending, inputs...)
	} else {
		d.Pending = append(inputs, d.Pending...)
	}
	t.observeMessages(inputs)
	d.NextIntent = "model"
	if len(group) > 0 {
		keys, err := loop.ProgressKeys(group)
		if err != nil {
			d.NextIntent = "invalid_tool"
		} else if reason := loop.RecordProgress(d, keys, group, run.Inputs); reason != "" {
			d.NextIntent = reason
		}
	}
	if len(d.Pending) == 0 && len(d.Runs) > 0 {
		d.NextIntent = "finish"
	}
	t.actionChange = false
	return t.checkpoint(running)
}

func (t *turn) actionNotification(a *v1.Action) *v1.ModelMessage {
	p := a.Proposal
	id := fmt.Sprintf("%s/%d", p.ActionId, a.Version)
	m := &v1.ModelMessage{Role: "user", Id: id, ParentId: p.AttemptId, Name: p.Call.Name}
	m.Content, m.Parts = actionOutput(a)
	m.Content = "Tool update for " + p.Call.Name + " (" + p.Call.Id + "): " + m.Content
	t.traceTool(a, m)
	return m
}

func (t *turn) observeMessages(inputs []*v1.ModelMessage) {
	if t.delivered == nil {
		t.delivered = map[string]uint64{}
	}
	for _, m := range inputs {
		if m.Role != "tool" && m.Name == "" {
			continue
		}
		id, version, ok := strings.Cut(m.Id, "/")
		if !ok {
			continue
		}
		if n, err := strconv.ParseUint(version, 10, 64); err == nil {
			t.delivered[id] = max(t.delivered[id], n)
		}
	}
}

type progressMessage struct{ actionID, message string }
type earlyTools struct {
	cancel    context.CancelFunc
	done      chan error
	updates   chan progressMessage
	wg        sync.WaitGroup
	remaining int
	failed    error // reported once every running call has ended
}

func (t *turn) stopTools() {
	if w := t.early; w != nil {
		w.cancel()
		w.wg.Wait()
		t.early = nil
	}
}

// A decision for a still-pending action may arrive while the model is
// streaming another answer. Claim once and let the adapter run concurrently.
// Only the turn owner changes the checkpoint and publishes progress.
func (t *turn) startApproved(ctx context.Context) error {
	if !t.actionChange || t.early != nil || t.state.NextIntent == "stopped" {
		return nil
	}
	batch, err := loop.Batch(t.input.Recovery.Actions, t.definitions(), time.Now().UnixMilli(), t.input.Plan.Budget.MaxParallel)
	if err != nil || len(batch) == 0 {
		return nil
	}
	err = t.launch(ctx, batch)
	if t.early != nil && t.early.remaining == 0 {
		// Nothing is running, so a later decision can start another batch.
		t.stopTools()
	}
	return err
}

func (t *turn) invokeBatch(ctx context.Context, batch []*v1.Action) error {
	defer t.elapsed(mTool, time.Now())
	if err := t.launch(ctx, batch); err != nil {
		return err
	}
	return t.waitTools(ctx)
}

// launch starts a batch. A call that cannot start never cancels one that already
// runs: a refusal is that call's own result, and a fault that can pass leaves the
// call approved for the next round.
func (t *turn) launch(ctx context.Context, batch []*v1.Action) error {
	if t.early != nil {
		return errors.New("action batch already running")
	}
	work, stop := context.WithCancel(ctx)
	w := &earlyTools{cancel: stop, done: make(chan error, len(batch)), updates: make(chan progressMessage, len(batch))}
	t.early = w
	for _, a := range batch {
		err := t.launchOne(ctx, work, a)
		if err != nil {
			if w.remaining == 0 || errors.Is(err, errSuperseded) || errors.Is(err, errCorrupt) || t.accessLost != nil {
				return err
			}
			if settled(err) {
				w.failed = err
			}
			return nil
		}
		if t.state.NextIntent == "stopped" || t.state.NextIntent == "action_rejected" {
			return nil
		}
	}
	return nil
}

func (t *turn) launchOne(ctx, work context.Context, a *v1.Action) error {
	j, w := t.j, t.early
	id := a.Proposal.ActionId
	if t.store.target(j) > j.Seen {
		if err := t.sync(ctx); err != nil {
			return err
		}
		if t.state.NextIntent == "stopped" || t.state.NextIntent == "action_rejected" {
			return nil
		}
		if a = t.input.Recovery.Actions[t.actionIndex[id]]; a.Status != "approved" {
			return nil
		}
	}
	p := a.Proposal
	def := t.definition(p.Call.Name)
	if !t.runnable(def, a) {
		return t.refused(ctx, id)
	}
	directoryAware := slices.Contains(t.input.GetPlan().GetFeatures(), deviceDirectoryFeature)
	var info device.Info
	var binding deviceBinding
	unreachable := false
	if a.Executor == "device" {
		var err error
		if info, err = t.lookupDevice(ctx, t.deviceTarget(p)); ctx.Err() != nil {
			return ctx.Err()
		}
		unreachable = err != nil
		if !unreachable && (info.Target != t.deviceTarget(p) || !deviceRoute(t.input.Plan.Gateway, info.Authority, info.RouteVersion)) {
			return invalid("device gateway route changed")
		}
		binding = deviceBinding{Gateway: fingerprint([]byte(t.cfg.GatewayURL)), Route: info.RouteVersion, Session: info.SessionEpoch, Started: time.Now().UnixMilli(), Version: a.Version}
	}
	if err := t.store.reserve(ctx, j, a); err != nil {
		return err
	}
	claim, err := t.actions.Claim(ctx, request(claimRequest(j, p, a.Executor, a.Version), t.cfg.ServiceToken))
	if err != nil {
		if definitive(connect.CodeOf(err)) {
			return t.refused(ctx, id)
		}
		return err
	}
	c := claim.Msg
	if c.DispatchId != p.DispatchId || !c.AlreadyDispatched && c.Grant == "" || !proto.Equal(c.Action.GetProposal(), p) || c.Action.Executor != a.Executor || c.Action.Version <= a.Version {
		return invalid("invalid grant")
	}
	if a.Executor == "device" && !c.AlreadyDispatched && info.Online {
		if t.devices == nil {
			t.devices = map[string]deviceBinding{}
		}
		t.devices[id] = binding
	}
	t.action(c.Action)
	if t.grants == nil {
		t.grants = map[string]string{}
	}
	if t.expiry == nil {
		t.expiry = map[string]int64{}
	}
	t.grants[id], t.expiry[id] = c.Grant, c.ExpiresAtMs
	t.view.action(ctx, t.pub, j, c.Action)
	// A crash after this boundary can query an existing receipt but
	// cannot turn a lost acknowledgement into a second invocation.
	if err = t.checkpoint(j.Phase); err != nil {
		return err
	}
	if c.AlreadyDispatched || c.Action.Status != "claimed" {
		return nil
	}
	// A stop or takeover may have raced the host claim.
	if err = t.store.reserve(ctx, j, a); err != nil {
		return err
	}
	deadline := c.ExpiresAtMs
	if deadline <= time.Now().UnixMilli() {
		return nil
	}
	input := &v1.InvokeToolRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: id, DispatchId: p.DispatchId, Grant: c.Grant, Call: p.Call, Target: p.Target, DefinitionVersion: p.DefinitionVersion, DeadlineMs: deadline}
	w.remaining++
	generation := j.Generation
	w.wg.Go(func() {
		child, cancel := context.WithDeadline(work, time.UnixMilli(deadline))
		defer cancel()
		var receipt *v1.Receipt
		var persistErr error
		if _, err := loop.Arguments(p.Call); err != nil {
			receipt = localFailure(input, "INVALID_ARGUMENTS", unreadableContent)
		} else if unreachable {
			receipt = t.gatewayFailure(p, binding, input)
		} else if a.Executor == "device" {
			receipt = t.deviceCall(child, p, binding, def, info, deadline, c, directoryAware)
		} else {
			receipt = t.adapterCall(child, input, w.updates)
		}
		if receipt != nil {
			persistErr = t.acceptReceipt(child, input.TurnId, generation, input.Epoch, c, receipt)
		}
		w.done <- persistErr
	})
	return nil
}

func (t *turn) runnable(def *v1.ToolDefinition, a *v1.Action) bool {
	return loop.Current(def, a) && t.permittedDeviceOwner(def, a.Proposal.DeviceOwnerId)
}

// refused ends one approved call that did not start. The host also refuses every
// call after a stop or a revocation, so ask it about the turn first. Its answer
// can also carry a newer plan, or its own reason for closing this call.
func (t *turn) refused(ctx context.Context, id string) error {
	runnable := func(a *v1.Action) bool { return t.runnable(t.definition(a.Proposal.Call.Name), a) }
	index := t.actionIndex[id]
	before := runnable(t.input.Recovery.Actions[index])
	t.j.Reconcile = true
	if err := t.sync(ctx); err != nil {
		return err
	}
	a := t.input.Recovery.Actions[index]
	if t.state.NextIntent == "stopped" || a.Status != "approved" || !before && runnable(a) {
		return nil
	}
	closed := proto.CloneOf(a)
	closed.Status, closed.DecisionContent = "expired", changedContent
	t.input.Recovery.Actions[index] = closed
	t.saved.changed(index)
	t.actionChange = true
	t.view.action(ctx, t.pub, t.j, closed)
	return nil
}

// executionLimit is when a granted call has to end. A takeover did not see the
// grant, so it allows the full time again. The host ends the call on time.
func (t *turn) executionLimit(a *v1.Action) int64 {
	if at := t.expiry[a.Proposal.ActionId]; at > 0 {
		return at
	}
	allowed := max(time.Minute, time.Duration(t.definition(a.Proposal.Call.Name).GetTimeoutMs())*time.Millisecond)
	return time.Now().Add(allowed).UnixMilli()
}

// gatewayFailure is the result of a granted device call that no gateway relayed.
func (t *turn) gatewayFailure(p *v1.Proposal, f deviceBinding, q *v1.InvokeToolRequest) *v1.Receipt {
	if t.input.GetPlan().GetDelegatedCall() != nil {
		return deviceReceipt(t.boundRequest(p, f), f.Started, device.Result{Status: "offline"})
	}
	return localFailure(q, "DEVICE_GATEWAY_UNREACHABLE", unreachableContent)
}

// localFailure is the result of a granted call that was never sent.
func localFailure(q *v1.InvokeToolRequest, code, content string) *v1.Receipt {
	raw, _ := json.Marshal(map[string]any{"success": false, "executed": false, "content": content, "error": map[string]any{"code": code, "message": content}})
	now := time.Now().UnixMilli()
	return &v1.Receipt{ReceiptId: "local-" + q.DispatchId, ActionId: q.ActionId, DispatchId: q.DispatchId, Status: "failed", ResultJson: string(raw), ResultDigest: sum(raw), StartedAtMs: now, FinishedAtMs: now}
}

func (t *turn) updates() <-chan progressMessage {
	if t.early == nil {
		return nil
	}
	return t.early.updates
}

func (t *turn) toolProgress(ctx context.Context, update progressMessage) {
	t.view.emit(ctx, t.pub, t.j, "action.progress", update.actionID, t.j.ViewSeq+1, map[string]any{"actionId": update.actionID, "message": update.message})
}

func (t *turn) waitTools(ctx context.Context) error {
	w := t.early
	if w == nil {
		return nil
	}
	defer t.stopTools()
	host := t.attend()
	defer host.timer.Stop()
	// As for a streaming answer, a refresh that fails for a moment is repeated
	// later and does not cancel the calls that are running.
	refresh := func() error {
		err := t.sync(ctx)
		if err != nil && !fatal(err) {
			host.schedule(true)
			return nil
		}
		host.schedule(false)
		return err
	}
	for w.remaining > 0 {
		if t.state.NextIntent == "stopped" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-host.timer.C:
			if err := refresh(); err != nil {
				return err
			}
		case <-t.signal:
			if t.store.target(t.j) > t.j.Seen {
				if err := refresh(); err != nil {
					return err
				}
			}
		case conn := <-t.pub.reopened():
			t.relive(ctx, conn)
		case update := <-w.updates:
			t.toolProgress(ctx, update)
		case err := <-w.done:
			w.remaining--
			if errors.Is(err, errSuperseded) {
				return err
			}
			if w.failed == nil {
				w.failed = err
			}
		}
	}
	if w.failed != nil {
		return w.failed
	}
	if err := t.sync(ctx); err != nil {
		return err
	}
	return t.checkpoint(running)
}

func (t *turn) adapterCall(ctx context.Context, input *v1.InvokeToolRequest, updates chan<- progressMessage) *v1.Receipt {
	stream, err := t.adapter.InvokeTool(ctx, request(input, t.cfg.ServiceToken))
	if err != nil {
		return nil
	}
	defer stream.Close()
	var seq uint64
	for stream.Receive() {
		msg := stream.Msg()
		seq++
		if msg.Seq != seq || msg.DispatchId != input.DispatchId {
			return nil
		}
		if msg.Progress != "" {
			select {
			case updates <- progressMessage{input.ActionId, msg.Progress}:
			default:
			}
		}
		if msg.Complete {
			return msg.Receipt
		}
	}
	return nil
}
