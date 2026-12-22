package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// A turn has exactly one writer. Provider and tool streams deliver frames to
// this owner so an inbox transition cannot race with a terminal decision.
type turn struct {
	*Service
	ctx          context.Context
	roots        runRoots
	actionParts  actionParts
	snapshotRun  int
	snapshotAt   time.Time
	inherited    *inheritedRuns
	partial      *v1.RunRecord
	tracePool    map[string]bool
	traceList    string
	traceDigest  string
	traceCount   int
	j            *job
	input        *v1.AcquireResponse
	state        *v1.RecoveryDelta
	signal       chan struct{}
	pub          *gateway.Publisher
	view         *liveView
	contextJSON  string
	prefix       []*v1.ModelMessage
	prefixDigest string
	renewBy      time.Time
	engine       compiler.Compiler
	compiled     *compiler.Compiled
	actionChange bool
	accessLost   error
	privateFrom  int
	speed        loop.Speed
	usage        turnUsage
	omitSampler  string
	attemptPanel string
	saved        progress
	delivered    map[string]uint64
	actionIndex  map[string]int
	devices      map[string]deviceBinding
}

var wire = proto.MarshalOptions{Deterministic: true}

func sum(b []byte) []byte         { d := sha256.Sum256(b); return d[:] }
func fingerprint(b []byte) string { return hex.EncodeToString(sum(b)) }
func invalid(reason string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(reason))
}

func (s *Service) executePlan(ctx context.Context, j *job, input *v1.AcquireResponse) error {
	t := &turn{Service: s, j: j, ctx: ctx, signal: make(chan struct{}, 1)}
	key := string(j.key())
	s.signals.Store(key, t.signal)
	defer s.signals.Delete(key)
	defer func() {
		if t.pub != nil {
			_ = t.pub.Close()
		}
	}()
	if j.Phase == notifying {
		return t.notifyEnd(ctx)
	}
	if input == nil {
		input = &v1.AcquireResponse{}
		t.input = input
		if err := t.reload(); err != nil {
			return err
		}
		// A lost Park or Commit acknowledgement is replayed directly against the
		// host. It can be authoritative even if the shared lease has since expired.
		if j.Phase != parking && j.Phase != committing {
			if err := t.repairMirror(); err != nil {
				return err
			}
		}
	}
	t.input = input
	if j.Phase == dispatched {
		// A prior complete prefix cannot cover the lost current attempt.
		j.TraceIncomplete = true
		t.restoreDraft(t.state, j.Epoch, j.RecordRevision, j.Attempt)
	}
	if j.Phase == claim {
		if err := t.importOwner(); err != nil {
			return err
		}
	}
	t.renewBy = time.Now()
	if j.Phase == claim {
		t.renewBy = t.renewBy.Add(renewInterval)
	}
	if err := validateDelegation(j.Turn, nil, input.Plan); err != nil {
		return err
	}
	if err := t.restore(); err != nil {
		return err
	}
	t.traceDraft()
	if input.Plan.DelegatedCall != nil {
		p := delegatedProposal(j.Turn, input.Plan)
		for _, a := range input.Recovery.Actions {
			if !validDelegatedAction(a, p) {
				return invalid("invalid recovered delegation")
			}
		}
	}
	t.view = s.newView(j)
	t.view.mu.Lock()
	t.view.data.ContextJson = t.contextJSON
	t.view.mu.Unlock()
	defer s.views.CompareAndDelete(j.Operation, t.view)
	if j.Phase == claim {
		j.Extended = true
		if err := t.checkpoint(running); err != nil {
			return err
		}
	}
	if j.TransferEpoch != 0 {
		if err := t.sync(ctx); err != nil {
			return err
		}
	}
	if j.Phase == dispatched {
		// A dispatch with no locally durable response is uncertain. Never replay it.
		t.state.NextIntent = "interrupted"
		if err := t.checkpoint(running); err != nil {
			return err
		}
	}
	if j.Phase == parking || j.Phase == committing {
		if err := t.boundary(ctx); err != nil || j.Phase != running {
			return err
		}
	}
	var err error
	t.pub, err = s.open(ctx, j)
	if err != nil {
		return err
	}
	t.resumeViews()
	t.view.status(ctx, t.pub, j, "running")
	if len(t.devices) > 0 && t.state.NextIntent == "actions" {
		if err = t.sync(ctx); err != nil {
			return err
		}
		if t.state.NextIntent != "stopped" {
			if err = t.probeDevices(ctx); err != nil {
				return err
			}
		}
	}
	for _, a := range input.Recovery.Actions {
		t.view.action(ctx, t.pub, j, a)
	}
	for j.Phase == running {
		if err = ctx.Err(); err != nil {
			return err
		}
		if s.store.target(j) > j.Seen || t.nextRenewal() <= 0 {
			if err = t.sync(ctx); err != nil {
				return err
			}
		}
		b := input.Plan.Budget
		if t.state.NextIntent != "interrupted" && b.DeadlineMs > 0 && time.Now().UnixMilli() >= b.DeadlineMs && t.state.NextIntent != "stopped" {
			t.state.NextIntent = "deadline"
		}
		switch {
		case j.MissingCheckpoint || t.state.NextIntent == "interrupted":
			err = t.seal(ctx)
		case (input.Plan.DelegatedCall != nil || t.state.NextIntent == "model" || t.state.NextIntent == "actions") && t.control != nil && !t.control.Available(ctx):
			return unavailable()
		case input.Plan.DelegatedCall != nil:
			err = t.delegate(ctx)
		case t.state.NextIntent == "model":
			if t.actionChange {
				t.state.NextIntent = "actions"
				continue
			}
			if reason := loop.Limit(b, t.state, time.Now().UnixMilli()); reason != "" {
				t.state.NextIntent = reason
				continue
			}
			err = t.model(ctx)
		case t.state.NextIntent == "actions":
			err = t.actionsStep(ctx)
		default:
			err = t.seal(ctx)
		}
		if err != nil {
			return err
		}
		if j.Phase == parking || j.Phase == committing {
			if err = t.boundary(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *turn) restore() error {
	defer t.elapsed(mRestore, time.Now())
	j, in := t.j, t.input
	plan := in.Plan
	if err := j.bindGateway(plan.GetGateway()); err != nil {
		return err
	}
	if plan.GetRoute().GetModel() == "" || plan.Route.Provider == "" || plan.Budget == nil || plan.Versions == nil || plan.Generation != j.Generation {
		return invalid("invalid plan")
	}
	for _, feature := range plan.Features {
		if !slices.Contains(t.capabilities(), feature) {
			return invalid("unsupported plan capability")
		}
	}
	j.Workspace, j.Assistant, j.Source = in.GetWorkspaceId(), in.AssistantMessageId, in.UserMessageId
	j.Viewer, j.Scope = in.GetViewerUserId(), in.ViewScope
	if (j.Scope == "visitor") != slices.Contains(plan.Features, "visitor.v1") {
		return invalid("visitor requires negotiated restricted delivery")
	}
	switch j.Scope {
	case "visitor":
		j.OriginActionID = ""
		if j.Viewer == "" {
			return invalid("visitor requires a current subject")
		}
	case "", "owner":
		j.OriginActionID = in.GetOriginActionId()
		if j.Viewer != "" && j.Viewer != j.User {
			return invalid("owner identity changed")
		}
	default:
		return invalid("unknown view scope")
	}
	local := t.state != nil
	if !local {
		t.state = &v1.RecoveryDelta{HistoryRev: j.Revision, NextIntent: "model"}
		// Acquisition history predates this generation. In particular an
		// older host might still include a previous turn's private fields.
		t.privateFrom = len(in.Messages)
	}
	if in.Recovery == nil {
		in.Recovery = &v1.Recovery{LastApplied: 1}
	}
	r := in.Recovery
	if len(r.Checkpoint) > 0 {
		if !bytes.Equal(sum(r.Checkpoint), r.Digest) || proto.Unmarshal(r.Checkpoint, t.state) != nil || t.state.HistoryRev != j.Revision {
			return invalid("invalid continuation")
		}
		// Host checkpoints span lease epochs. The new owner can recover
		// actions and visible text, but cannot attest the old wire prefix.
		t.privateFrom = len(t.history())
	} else if !local && len(r.Actions) > 0 {
		t.state.NextIntent = "actions"
	}
	j.Seen, j.TraceSeq = r.LastApplied, r.TraceSeq
	// A failed host request can follow a successful view publication. Retry
	// scheduling saves the job without rewriting the business checkpoint.
	j.ViewSeq = max(j.ViewSeq, t.state.ViewSeq)
	t.restoreProjection()
	j.PublicSeq = max(j.PublicSeq, t.state.PublicViewSeq)
	t.contextJSON = t.state.ContextJson
	t.actionIndex = map[string]int{}
	for i, a := range r.Actions {
		if a.GetProposal().GetCall() == nil || a.Proposal.ActionId == "" {
			return invalid("invalid restored action")
		}
		if _, ok := t.actionIndex[a.Proposal.ActionId]; ok {
			return invalid("duplicate restored action")
		}
		t.actionIndex[a.Proposal.ActionId] = i
	}
	for _, run := range t.state.Runs {
		t.observeMessages(run.Inputs)
	}
	t.observeMessages(t.state.Pending)
	r.Checkpoint, r.Digest = nil, nil
	t.engine.AppendOnly = true
	t.state.DispatchSeq = max(t.state.DispatchSeq, uint64(len(t.state.Runs)))
	if err := t.apply(r.Commands, in.AcceptedSeq); err != nil {
		return err
	}
	r.Commands = nil
	return nil
}

func (t *turn) recovery() (*v1.Recovery, error) {
	j := t.j
	t.state.ViewSeq = j.ViewSeq
	t.state.PublicViewSeq = j.PublicSeq
	t.state.ContextJson = t.contextJSON
	checkpoint, err := wire.Marshal(t.state)
	if err != nil {
		return nil, err
	}
	return &v1.Recovery{NextRun: uint32(len(t.state.Runs) + 1), LastApplied: j.Seen, TraceSeq: j.TraceSeq, Checkpoint: checkpoint, Digest: sum(checkpoint), CauseId: t.input.Plan.CauseId}, nil
}

func (t *turn) checkpoint(next phase) error {
	if t.accessLost != nil {
		return t.accessLost
	}
	defer t.elapsed(mCheckpoint, time.Now())
	j := t.j
	t.state.ViewSeq, t.state.PublicViewSeq, t.state.ContextJson = j.ViewSeq, j.PublicSeq, t.contextJSON
	t.input.AcceptedSeq = j.Seen
	if j.SharedID != "" && j.MirrorStarted == 0 {
		j.MirrorStarted = time.Now().UnixMilli()
	}
	writes, err := t.changes()
	if err != nil {
		return err
	}
	writes.diagnostics = j.traceRecords
	j.Resume, j.writes = nil, writes
	j.Retries, j.Phase = 0, next
	if err = t.store.update(j, 0); err != nil {
		return err
	}
	t.saved.track(t)
	return t.replicate(writes, false)
}

// An admission can expire before the underlying owner lease. Anchor the
// heartbeat to the previous Sync, not the start of each model or action.
// Parked jobs do not hold a worker or run this timer.
const renewInterval = 90 * time.Second

func (t *turn) nextRenewal() time.Duration {
	wait := time.Until(t.renewBy)
	if lease := t.input.Plan.LeaseUntilMs; lease > 0 {
		wait = min(wait, time.Until(time.UnixMilli(lease).Add(-30*time.Second)))
	}
	return wait
}

func (t *turn) sync(ctx context.Context) error {
	j := t.j
	renewBy := time.Now().Add(renewInterval)
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	started := time.Now()
	req := &v1.SyncRequest{TurnId: j.Turn, Epoch: j.Epoch, LastApplied: j.Seen, HistoryRev: j.Revision, Versions: t.input.Plan.Versions, WorkerId: t.store.workerID}
	if j.TransferEpoch != 0 {
		req.Transfer = &v1.TransferReceipt{PriorEpoch: j.TransferEpoch, TraceSeq: j.TransferTrace, Recovered: !j.MissingCheckpoint}
	}
	var cached []*v1.Command
	if t.control != nil && t.store.target(j) > j.Seen {
		cached = t.cachedCommands(call, req)
	}
	response, err := t.host.Sync(call, request(req, t.cfg.ServiceToken))
	t.elapsed(mSync, started)
	if err != nil {
		return err
	}
	res := response.Msg
	if res.Revoked {
		t.state.NextIntent = "stopped"
		// A zero lease means the host has already sealed the turn. Older
		// hosts revoke but still require a normal stopped commit.
		if res.LeaseUntilMs == 0 {
			t.accessLost = connect.NewError(connect.CodePermissionDenied, errors.New("turn access revoked"))
			t.cancelBoundDevices(ctx)
			t.retire(j.TransferEpoch)
			t.retire(j.Epoch)
			return t.accessLost
		}
		return nil
	}
	if res.UseCachedCommands {
		if len(cached) == 0 || res.AcceptedSeq != req.CachedThrough || len(res.Commands) != 0 {
			return invalid("invalid control acknowledgement")
		}
		res.Commands = cached
	}
	if res.HistoryRev != j.Revision {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("stale history"))
	}
	if res.Plan != nil {
		if !proto.Equal(t.input.Plan.Gateway, res.Plan.Gateway) {
			return invalid("gateway route cannot change during execution")
		}
		if (j.Scope == "visitor") != slices.Contains(res.Plan.Features, "visitor.v1") {
			return invalid("view scope cannot change during execution")
		}
		if res.Plan.Generation != j.Generation || res.Plan.Route == nil || res.Plan.Versions == nil || res.Plan.Budget == nil {
			return invalid("invalid replacement plan")
		}
		if err := validateDelegation(j.Turn, t.input.Plan, res.Plan); err != nil {
			return err
		}
		for _, feature := range res.Plan.Features {
			if !slices.Contains(t.capabilities(), feature) {
				return invalid("unsupported replacement capability")
			}
		}
		// A change to policy, instructions, tools, or the authorized route
		// breaks signed continuity even if the provider label is unchanged.
		if !proto.Equal(res.Plan.Versions, t.input.Plan.Versions) || !proto.Equal(res.Plan.Route, t.input.Plan.Route) {
			t.privateFrom = len(t.history())
			t.usage = turnUsage{}
			t.omitSampler = ""
		}
		t.input.Plan = res.Plan
		t.input.SystemRole = ""
		t.prefix = nil
		t.prefixDigest = ""
	}
	t.retire(j.TransferEpoch)
	j.TransferEpoch, j.TransferTrace = 0, 0
	t.input.Plan.LeaseUntilMs = res.LeaseUntilMs
	t.renewBy = renewBy
	if err = t.apply(res.Commands, res.AcceptedSeq); err != nil {
		return err
	}
	for _, cmd := range res.Commands {
		if cmd.Action != nil {
			t.view.action(ctx, t.pub, j, cmd.Action)
		}
		t.view.emit(ctx, t.pub, j, "command.applied", cmd.CommandId, cmd.Seq, map[string]any{"commandId": cmd.CommandId, "kind": cmd.Kind, "seq": cmd.Seq})
	}
	return nil
}

func (t *turn) action(a *v1.Action) {
	actions := t.input.Recovery.Actions
	if i, ok := t.actionIndex[a.Proposal.ActionId]; ok {
		if a.Version > actions[i].Version {
			actions[i] = a
			if a.Status != "claimed" {
				delete(t.devices, a.Proposal.ActionId)
			}
			t.saved.changed(i)
		}
		return
	}
	if t.actionIndex == nil {
		t.actionIndex = map[string]int{}
	}
	t.actionIndex[a.Proposal.ActionId] = len(actions)
	t.saved.changed(len(actions))
	t.input.Recovery.Actions = append(actions, a)
}

func (t *turn) apply(commands []*v1.Command, high uint64) error {
	for _, cmd := range commands {
		if cmd.Seq <= t.j.Seen {
			continue
		}
		if cmd.Seq != t.j.Seen+1 {
			return errors.New("non-contiguous inbox")
		}
		if cmd.Action != nil {
			if cmd.Action.GetProposal().GetCall() == nil {
				return invalid("empty action")
			}
			if t.input.GetPlan().GetDelegatedCall() != nil && !validDelegatedAction(cmd.Action, delegatedProposal(t.j.Turn, t.input.Plan)) {
				return invalid("mismatched delegated action")
			}
			t.action(cmd.Action)
		}
		if t.state.NextIntent != "stopped" {
			switch cmd.Kind {
			case "stop":
				t.state.NextIntent = "stopped"
			case "steer":
				t.state.Pending = append(t.state.Pending, &v1.ModelMessage{Id: cmd.MessageId, Role: "user", Content: cmd.Text})
				if t.state.NextIntent == "finish" {
					t.state.NextIntent = "model"
				}
			case "decision", "receipt", "expire":
				t.actionChange = true
				if t.state.NextIntent == "finish" {
					t.state.NextIntent = "actions"
				}
			case "switch", "followUp", "start":
				// The host owns switched routes and the successor for a follow-up.
			default:
				return invalid("unsupported inbox command")
			}
		}
		t.j.Seen = cmd.Seq
	}
	if t.j.Seen != high {
		return errors.New("missing inbox command")
	}
	return nil
}

func (t *turn) park(wait []string, until int64) error {
	j := t.j
	t.retainDeviceBindings()
	r, err := t.recovery()
	if err != nil {
		return err
	}
	req := &v1.ParkRequest{TurnId: j.Turn, ParkId: fmt.Sprintf("park-%s-%d", j.ClaimID, j.Seen), Epoch: j.Epoch, SeenSeq: j.Seen, HistoryRev: j.Revision, Recovery: r, WaitFor: wait, DeadlineMs: until, Reason: "action"}
	j.Park, err = wire.Marshal(req)
	if err != nil {
		return err
	}
	return t.checkpoint(parking)
}

func (t *turn) seal(ctx context.Context) error {
	j, d := t.j, t.state
	if j.MissingCheckpoint {
		return t.commitCheckpoint(&v1.ModelResult{CauseId: t.input.Plan.CauseId, TraceSeq: j.TraceSeq, FinishReason: "interrupted", ErrorMessage: "Shared checkpoint unavailable"})
	}
	if d.NextIntent == "stopped" || d.NextIntent == "deadline" {
		t.cancelBoundDevices(ctx)
	}
	result := &v1.ModelResult{AttemptId: j.Attempt, Runs: d.Runs, Actions: t.input.Recovery.Actions, CauseId: t.input.Plan.CauseId, TraceSeq: j.TraceSeq, ContextJson: t.contextJSON}
	if len(d.Runs) > 0 {
		last := d.Runs[len(d.Runs)-1]
		result.AttemptId = last.AttemptId
		result.OutputText, result.Reasoning = last.Response.GetContent(), last.Response.GetReasoning()
		result.FinishReason, result.Usage = last.FinishReason, last.Usage
	}
	if d.NextIntent != "finish" {
		result.FinishReason = d.NextIntent
		switch d.NextIntent {
		case "stopped", "max_steps", "tool_call_repeat_limit":
			// Normal policy stops preserve the successful provider attempts
			// and committed actions. The host projects the terminal notice.
		default:
			result.ErrorMessage = "Turn ended: " + d.NextIntent
		}
	}
	return t.commitCheckpoint(result)
}

func (t *turn) commitCheckpoint(result *v1.ModelResult) error {
	if err := stageCommit(t.j, result); err != nil {
		return err
	}
	return t.checkpoint(committing)
}

// On INBOX_AHEAD the host did not seal. Reconcile the accepted commands
// against the saved output. Transport failure retries only the original RPC.
func (t *turn) boundary(ctx context.Context) error {
	j := t.j
	var err error
	switch j.Phase {
	case parking:
		msg := &v1.ParkRequest{}
		if err = proto.Unmarshal(j.Park, msg); err != nil {
			return err
		}
		var res *connect.Response[v1.ParkResponse]
		started := time.Now()
		res, err = t.host.Park(ctx, request(msg, t.cfg.ServiceToken))
		t.elapsed(mPark, started)
		if err == nil && res.Msg.Parked {
			t.retire(j.Epoch)
			j.Phase = parked
			t.view.status(ctx, t.pub, j, "waiting")
			return nil
		}
	case committing:
		msg := &v1.CommitRequest{}
		if err = proto.Unmarshal(j.Commit, msg); err != nil {
			return err
		}
		var res *connect.Response[v1.CommitResponse]
		started := time.Now()
		res, err = t.host.Commit(ctx, request(msg, t.cfg.ServiceToken))
		t.elapsed(mCommit, started)
		if err == nil {
			ack := res.Msg
			if ack.FinalEventId == "" || ack.CommittedRevision <= j.Revision {
				return errors.New("invalid commit acknowledgement")
			}
			t.retire(j.Epoch)
			j.FinalID, j.FinalRevision, j.Pending = ack.FinalEventId, ack.CommittedRevision, ack.PendingCount
			j.EventTime = time.Now().UnixMilli()
			j.Phase = notifying
			j.Commit, j.Resume = nil, nil
			if err = t.finalize(); err != nil {
				return err
			}
			return t.notifyEnd(ctx)
		}
	}
	if err != nil {
		var fault *connect.Error
		if !errors.As(err, &fault) || fault.Code() != connect.CodeAborted {
			return err
		}
		if fault.Message() != "INBOX_AHEAD" {
			return connect.NewError(connect.CodeFailedPrecondition, errors.New("host revision changed"))
		}
	}
	if err = t.sync(ctx); err != nil {
		return err
	}
	// A locally resumed boundary skipped the mirror until the host had
	// resolved the previous Park/Commit. Restore its iteration hashes before
	// appending commands that beat the seal.
	if j.SharedID != "" && len(t.roots) != len(t.state.Runs) {
		if err = t.repairMirror(); err != nil {
			return err
		}
	}
	j.Park, j.Commit = nil, nil
	return t.checkpoint(running)
}

func (t *turn) notifyEnd(ctx context.Context) error {
	defer t.elapsed(mNotify, time.Now())
	// The committed job holds the exact base for both final projections.
	// On a lost ACK replay their original IDs, timestamps and bytes, even
	// when the publisher has already accepted one or both of them.
	terminalJob := *t.j
	j := &terminalJob
	if t.pub == nil {
		pub, err := t.open(ctx, j)
		if err != nil {
			return err
		}
		t.pub = pub
	}
	if t.view == nil {
		t.view = &liveView{data: &v1.SnapshotResponse{}}
	}
	t.view.emit(ctx, t.pub, j, "history.committed", j.Topic, j.FinalRevision, map[string]any{"historyRev": j.FinalRevision, "pendingCount": j.Pending, "turnId": j.Turn})
	t.view.emit(ctx, t.pub, j, "result.available", j.Turn, j.FinalRevision, map[string]any{"operationId": j.Operation, "status": j.Reason})
	terminal := map[string]any{"reason": j.Reason, "historyRev": j.FinalRevision}
	if j.Scope != "visitor" {
		terminal["pendingCount"] = j.Pending
	}
	return t.pub.End(ctx, j.FinalID, event(j, "agent_runtime_end", terminal, j.EventTime))
}
