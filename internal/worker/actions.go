package worker

import (
	"context"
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

func (t *turn) register(ctx context.Context, run *v1.RunRecord) error {
	j := t.j
	defs := t.definitions()
	calls := run.Response.ToolCalls
	_, err := loop.Validate(calls, defs)
	if err != nil {
		return invalid("invalid tool group")
	}
	batch := &v1.RegisterRequest{TurnId: j.Turn, Epoch: j.Epoch, Versions: t.input.Plan.Versions, RegistrationId: "tools-" + run.AttemptId}
	ids := make([]string, len(calls))
	for i, call := range calls {
		def := defs[call.Name]
		if !t.permittedDeviceOwner(def, def.GetDeviceOwnerId()) {
			return invalid("invalid workspace device authority")
		}
		if t.compiled != nil {
			frozen := false
			for _, original := range t.compiled.Plan.Tools {
				if original.Name == def.Name && original.Version == def.Version && original.Target == def.Target && original.Executor == def.Executor {
					frozen = true
					break
				}
			}
			if !frozen {
				return invalid("tool changed after model dispatch")
			}
		}
		key := fingerprint([]byte(fmt.Sprintf("%s/%s/%d", j.Turn, run.AttemptId, i)))
		deadline := run.FinishedAtMs + def.TimeoutMs
		if def.TimeoutMs <= 0 {
			deadline = run.FinishedAtMs + 120000
		}
		if end := t.input.Plan.Budget.DeadlineMs; end > 0 {
			deadline = min(deadline, end)
		}
		ids[i] = "act_" + key
		batch.Proposals = append(batch.Proposals, &v1.Proposal{ActionId: ids[i], OriginTurn: j.Turn, OwnerTurn: j.Turn, Call: call, ArgsDigest: sum([]byte(call.ArgumentsJson)), Target: def.Target, DeviceOwnerId: def.DeviceOwnerId, DispatchId: "dispatch_" + key, DefinitionVersion: def.Version, DeadlineMs: deadline, IterationNo: run.IterationNo, AttemptId: run.AttemptId})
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
			if !proto.Equal(a.GetProposal(), p) || a.Version == 0 || a.Executor != defs[p.Call.Name].Executor {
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
			// Do not offer a new approval or reserve an action after reaching
			// the iteration limit. No dispatch would be legal at this point.
			if reason := loop.Limit(t.input.Plan.Budget, d, time.Now().UnixMilli()); reason != "" {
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
		budget := t.input.Plan.Budget
		if reason := loop.Limit(budget, d, time.Now().UnixMilli()); reason != "" {
			d.NextIntent = reason
			return nil
		}
		batch, err := loop.Batch(t.input.Recovery.Actions, t.definitions(), time.Now().UnixMilli(), budget.MaxParallel)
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

// A turn keeps working while a person decides. Only sub-agents wait: a pending
// child call, and any pending call inside a child, whose answer is returned to
// the parent as soon as it ends.
func (t *turn) awaitsApproval(a *v1.Action) bool {
	if a.Status != "pending" || !a.WaitInTurn {
		return false
	}
	return t.input.Plan.Budget.GetParentTurn() != "" || a.Executor != "device" && a.Executor != "browser"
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
			if until == 0 || p.DeadlineMs < until {
				until = p.DeadlineMs
			}
		}
	}
	if len(wait) > 0 {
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
		} else if loop.RecordProgress(d, keys, group, run.Inputs) {
			d.NextIntent = "tool_call_repeat_limit"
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
	if err != nil && t.early != nil && t.early.remaining == 0 {
		// Nothing left this process, so the same batch can be tried again.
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

func (t *turn) launch(ctx context.Context, batch []*v1.Action) error {
	if t.early != nil {
		return errors.New("action batch already running")
	}
	work, stop := context.WithCancel(ctx)
	w := &earlyTools{cancel: stop, done: make(chan error, len(batch)), updates: make(chan progressMessage, len(batch))}
	t.early = w
	j := t.j
	for _, a := range batch {
		if t.store.target(j) > j.Seen {
			if err := t.sync(ctx); err != nil {
				return err
			}
			if t.state.NextIntent == "stopped" || t.state.NextIntent == "action_rejected" {
				return nil
			}
		}
		p := a.Proposal
		def := t.definition(p.Call.Name)
		directoryAware := slices.Contains(t.input.GetPlan().GetFeatures(), deviceDirectoryFeature)
		if !t.permittedDeviceOwner(def, p.DeviceOwnerId) || def.Version != p.DefinitionVersion || def.Target != p.Target {
			return invalid("expired definition")
		}
		var info device.Info
		var binding deviceBinding
		if a.Executor == "device" {
			var err error
			lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
			info, err = t.deviceClient().Lookup(lookup, t.deviceTarget(p))
			cancel()
			if err != nil {
				return err
			}
			if info.Target != t.deviceTarget(p) || !deviceRoute(t.input.Plan.Gateway, info.Authority, info.RouteVersion) {
				return invalid("device gateway route changed")
			}
			binding = deviceBinding{Gateway: fingerprint([]byte(t.cfg.GatewayURL)), Route: info.RouteVersion, Session: info.SessionEpoch, Started: time.Now().UnixMilli(), Version: a.Version}
		}
		if err := t.store.reserve(ctx, j, a); err != nil {
			return err
		}
		claim, err := t.actions.Claim(ctx, request(claimRequest(j, p, a.Executor, a.Version), t.cfg.ServiceToken))
		if err != nil {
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
			t.devices[p.ActionId] = binding
		}
		t.action(c.Action)
		if t.grants == nil {
			t.grants = map[string]string{}
		}
		t.grants[p.ActionId] = c.Grant
		t.view.action(ctx, t.pub, j, c.Action)
		// A crash after this boundary can query an existing receipt but
		// cannot turn a lost acknowledgement into a second invocation.
		if err = t.checkpoint(j.Phase); err != nil {
			return err
		}
		if c.AlreadyDispatched || c.Action.Status != "claimed" {
			continue
		}
		// A stop or takeover may have raced the host claim.
		if err = t.store.reserve(ctx, j, a); err != nil {
			return err
		}
		deadline := min(c.ExpiresAtMs, p.DeadlineMs)
		if deadline <= time.Now().UnixMilli() {
			continue
		}
		input := &v1.InvokeToolRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, DispatchId: p.DispatchId, Grant: c.Grant, Call: p.Call, Target: p.Target, DefinitionVersion: p.DefinitionVersion, DeadlineMs: deadline}
		w.remaining++
		generation := j.Generation
		w.wg.Go(func() {
			child, cancel := context.WithDeadline(work, time.UnixMilli(deadline))
			defer cancel()
			var receipt *v1.Receipt
			var persistErr error
			if a.Executor == "device" {
				receipt = t.deviceCall(child, p, binding, def, info, deadline, c, directoryAware)
			} else {
				receipt = t.adapterCall(child, input, w.updates)
			}
			if receipt != nil {
				persistErr = t.acceptReceipt(child, input.TurnId, generation, input.Epoch, c, receipt)
			}
			w.done <- persistErr
		})
	}
	return nil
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
	timer := time.NewTimer(t.nextRenewal())
	defer timer.Stop()
	for w.remaining > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if err := t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
				return err
			}
			timer.Reset(t.nextRenewal())
		case <-t.signal:
			if t.store.target(t.j) > t.j.Seen {
				if err := t.sync(ctx); err != nil || t.state.NextIntent == "stopped" {
					return err
				}
				timer.Reset(t.nextRenewal())
			}
		case conn := <-t.pub.reopened():
			t.relive(ctx, conn)
		case update := <-w.updates:
			t.toolProgress(ctx, update)
		case err := <-w.done:
			w.remaining--
			if err != nil {
				return err
			}
		}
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
