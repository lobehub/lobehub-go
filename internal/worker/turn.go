package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
)

// A turn has exactly one writer. Provider and tool streams deliver frames to
// this owner so an inbox transition cannot race with a terminal decision.
type turn struct {
	*Service
	ctx            context.Context
	partial        *v1.RunRecord
	tracePool      map[string]bool
	traceList      string
	traceDigest    string
	traceCount     int
	j              *job
	accounting     compiler.Accounting
	inflightInputs []*v1.ModelMessage
	input          *v1.AcquireResponse
	state          *v1.RecoveryDelta
	signal         chan struct{}
	pub            *relay
	view           *liveView
	contextJSON    string
	prefix         []*v1.ModelMessage
	prefixDigest   string
	renewBy        time.Time
	engine         compiler.Compiler
	compiled       *compiler.Compiled
	actionChange   bool
	accessLost     error
	privateFrom    int
	covered        map[string]bool // live messages the history already accounts for
	speed          loop.Speed
	usage          turnUsage
	attemptPanel   string
	saved          progress
	delivered      map[string]uint64
	grants         map[string]string
	expiry         map[string]int64
	shown          []*v1.ToolDefinition
	early          *earlyTools
	actionIndex    map[string]int
	devices        map[string]deviceBinding
	corrected      map[string]*v1.ModelMessage // answers whose call a person corrected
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
	defer t.stopTools()
	defer func() { t.pub.close() }()
	if j.Phase == notifying {
		return t.notifyEnd(ctx)
	}
	var authorized *v1.AcquireResponse
	if j.RecordRevision != 0 {
		if err := t.reload(); err != nil {
			return err
		}
		authorized = input
		input = t.input
	} else {
		if input == nil {
			return errCorrupt
		}
		t.input = input
	}
	if j.Phase == dispatched {
		j.TraceIncomplete = true
		t.restoreDraft(t.state, j.priorEpoch, j.RecordRevision, j.Attempt)
	}
	t.renewBy = time.Now().Add(s.renewEvery())
	if err := validateDelegation(j.Turn, nil, input.Plan); err != nil {
		return err
	}
	if err := t.restore(); err != nil {
		return err
	}
	if authorized != nil {
		if err := t.rebase(authorized.HistoryRev); err != nil {
			return err
		}
		if err := t.replacePlan(authorized.Plan); err != nil {
			return err
		}
		t.input.SystemRole = authorized.SystemRole
		// The host can have compacted the history after the last checkpoint.
		if authorized.Baseline != "" && authorized.Baseline != t.input.Baseline {
			t.replaceHistory(&v1.HistoryBaseline{Digest: authorized.Baseline, Messages: authorized.Messages, CoveredIds: authorized.CoveredIds})
		}
		// A claim already recorded by the host can be newer than the last
		// Redis checkpoint. It is evidence of possible execution, never
		// permission to re-send the same side effect.
		for _, a := range authorized.Recovery.GetActions() {
			if a.GetProposal().GetCall() == nil || a.Proposal.OwnerTurn != j.Turn {
				return invalid("invalid recovered action")
			}
			if idx, ok := t.actionIndex[a.Proposal.ActionId]; ok {
				saved := t.input.Recovery.Actions[idx]
				if a.Version < saved.Version || !sameProposal(saved, a) {
					return invalid("stale action recovery")
				}
				if a.Version == saved.Version {
					continue
				}
			}
			t.action(a)
			t.markAction(a)
		}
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
	if j.acquire {
		if j.Phase == dispatched {
			// A dispatch with no durable response is uncertain. Do not resend it.
			t.state.NextIntent = "interrupted"
		}
		j.Extended = true
		if err := t.checkpoint(running); err != nil {
			return err
		}
		t.retire(j.priorEpoch)
		if t.j.Reconcile || t.store.target(j) > j.Seen {
			if err := t.sync(ctx); err != nil {
				return err
			}
		}
	}
	if j.Phase == parking || j.Phase == committing {
		if err := t.boundary(ctx); err != nil || j.Phase != running {
			return err
		}
	}
	var err error
	t.pub = t.connect(ctx)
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
		t.resumeLive(ctx)
		if j.Reconcile || s.store.target(j) > j.Seen || t.nextRenewal() <= 0 {
			if err = t.sync(ctx); err != nil {
				return err
			}
		}
		if t.draining() && (t.state.NextIntent == "model" || t.state.NextIntent == "actions") {
			// Tools already running here finish first and keep their receipts.
			if t.early == nil {
				return t.handOver()
			}
			if err = t.waitTools(ctx); err != nil {
				return err
			}
			continue
		}
		switch {
		case t.state.NextIntent == "interrupted":
			err = t.seal(ctx)
		case input.Plan.DelegatedCall != nil:
			err = t.delegate(ctx)
		case t.state.NextIntent == "model":
			if t.actionChange {
				t.state.NextIntent = "actions"
				continue
			}
			if j.Closed {
				t.state.NextIntent = "finish"
				continue
			}
			if reason := t.limit(); reason == "budget" {
				t.state.NextIntent = reason
				continue
			}
			if j.FollowUps || j.AdoptIteration != 0 {
				if err = t.adopt(ctx); err != nil {
					return err
				}
				continue
			}
			if err = t.savePrevious(ctx); err != nil {
				return err
			}
			err = t.model(ctx)
		case t.state.NextIntent == "actions":
			err = t.actionsStep(ctx)
		case t.shouldAdopt():
			err = t.adopt(ctx)
		default:
			err = t.seal(ctx)
		}
		if errors.Is(err, errInboxAhead) {
			if err = t.inboxAhead(ctx, false); err != nil {
				return err
			}
			continue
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
	t.bindTrace(j, plan)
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
	t.indexCovered()
	local := t.state != nil
	if local && j.priorEpoch != j.Epoch {
		t.privateFrom = len(t.history())
	}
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
	if !local && len(r.Actions) > 0 {
		t.state.NextIntent = "actions"
	}
	// The host may observe more accepted commands while Acquire is in
	// flight. Only a successfully applied Redis command advances Seen.
	r.LastApplied, r.TraceSeq = j.Seen, j.TraceSeq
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
	// A crash can separate durable command consumption from the next
	// action boundary. Rebuild unreported work from action versions.
	if local && (t.state.NextIntent == "model" || t.state.NextIntent == "finish") {
		for _, a := range r.Actions {
			t.markAction(a)
		}
	}
	r.Checkpoint, r.Digest = nil, nil
	t.engine.AppendOnly = true
	t.state.DispatchSeq = max(t.state.DispatchSeq, uint64(len(t.state.Runs)))
	r.Commands = nil
	return nil
}

// handOver leaves the remaining steps to another worker during a rollout.
func (t *turn) handOver() error {
	if err := t.checkpoint(running); err != nil {
		return err
	}
	return errHandover
}

func (t *turn) checkpoint(next phase) error {
	if t.accessLost != nil {
		return t.accessLost
	}
	defer t.elapsed(mCheckpoint, time.Now())
	j := t.j
	t.state.ViewSeq, t.state.PublicViewSeq, t.state.ContextJson = j.ViewSeq, j.PublicSeq, t.contextJSON
	t.input.AcceptedSeq = j.Seen
	pending := t.state.Pending
	if next == dispatched && len(t.inflightInputs) > 0 {
		t.state.Pending = append(slices.Clone(t.inflightInputs), pending...)
	}
	writes, err := t.changes()
	t.state.Pending = pending
	if err != nil {
		return err
	}
	j.writes = writes
	j.Retries, j.Phase = 0, next
	if err = t.store.update(j, 0); err != nil {
		return err
	}
	t.saved.track(t)
	return nil
}

// Redis leases are renewed independently by keepLease. This interval
// limits the cost of refreshing host authorization for a long-lived call.
const renewInterval = 90 * time.Second

func (s *Service) renewEvery() time.Duration {
	if s.cfg.renewal > 0 {
		return s.cfg.renewal
	}
	return renewInterval
}

func (t *turn) nextRenewal() time.Duration { return time.Until(t.renewBy) }

func (t *turn) replacePlan(plan *v1.Plan) error {
	if !proto.Equal(t.input.Plan.Gateway, plan.GetGateway()) || plan.GetGeneration() != t.j.Generation || plan.Route == nil || plan.Budget == nil || plan.Versions == nil ||
		(t.j.Scope == "visitor") != slices.Contains(plan.Features, "visitor.v1") {
		return invalid("invalid replacement plan")
	}
	if err := validateDelegation(t.j.Turn, t.input.Plan, plan); err != nil {
		return err
	}
	for _, feature := range plan.Features {
		if !slices.Contains(t.capabilities(), feature) {
			return invalid("unsupported replacement capability")
		}
	}
	if !proto.Equal(t.input.Plan.Route, plan.Route) || !proto.Equal(t.input.Plan.Versions, plan.Versions) {
		t.privateFrom = len(t.history())
		t.usage = turnUsage{}
	}
	t.bindTrace(t.j, plan)
	t.input.Plan = plan
	t.input.SystemRole = ""
	t.prefix, t.prefixDigest = nil, ""
	return nil
}
func (t *turn) action(a *v1.Action) {
	actions := t.input.Recovery.Actions
	if i, ok := t.actionIndex[a.Proposal.ActionId]; ok {
		if a.Version == actions[i].Version && a.Status == "rejected" && actions[i].Status == a.Status &&
			actions[i].DecisionContent == "" && a.DecisionContent != "" {
			actions[i].DecisionContent = a.DecisionContent
			t.saved.changed(i)
		}
		if old := actions[i]; a.Version > old.Version {
			// The host closes a call that was already answered here. The model
			// has nothing new to read.
			if old.Status == "expired" && a.Status == old.Status && a.DecisionContent == old.DecisionContent && t.delivered[a.Proposal.ActionId] >= old.Version {
				t.delivered[a.Proposal.ActionId] = a.Version
			}
			if old.Proposal.GetCall().GetArgumentsJson() != a.Proposal.Call.ArgumentsJson {
				clear(t.corrected)
			}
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
			if cmd.Kind == "decision" && cmd.Action.Status == "rejected" && cmd.Action.DecisionContent == "" {
				cmd.Action.DecisionContent = cmd.Text
			}
			t.action(cmd.Action)
		}
		if t.state.NextIntent != "stopped" {
			switch cmd.Kind {
			case "stop":
				t.state.NextIntent = "stopped"
			case "followUps":
				t.j.FollowUps = true
				t.j.FollowUpSeq = cmd.Seq
			case "decision", "receipt", "expire":
				t.markAction(cmd.Action)
				if cmd.Action == nil {
					t.j.Reconcile = true
				}
			case "switch", "invalidate":
				t.j.Reconcile = true
			case "start":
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
	// Park exposes only a bounded reconnect projection to the host. The
	// complete, signed checkpoint remains in Redis under this exact epoch.
	view := &v1.RecoveryDelta{HistoryRev: j.Revision, NextIntent: t.state.NextIntent, ViewSeq: j.ViewSeq, PublicViewSeq: j.PublicSeq, ContextJson: t.contextJSON}
	if n := len(t.state.Runs); n > 0 {
		last := t.state.Runs[n-1]
		text := last.Response.GetContent()
		if len(text) > 8192 {
			end := 8192
			for !utf8.RuneStart(text[end]) {
				end--
			}
			text = text[:end]
		}
		view.Runs = []*v1.RunRecord{{AttemptId: last.AttemptId, Response: &v1.ModelMessage{Content: text}}}
	}
	body, err := wire.Marshal(view)
	if err != nil {
		return err
	}
	r := &v1.Recovery{LastApplied: j.Seen, NextRun: uint32(len(t.state.Runs) + 1), TraceSeq: j.TraceSeq, CauseId: t.input.Plan.CauseId, Checkpoint: body, Digest: sum(body)}
	if until <= 0 {
		until = t.input.Plan.Budget.DeadlineMs
	}
	if until <= 0 {
		return invalid("missing action deadline")
	}
	j.DeadlineMS = until
	req := &v1.ParkRequest{TurnId: j.Turn, ParkId: fmt.Sprintf("park-%s-%d", j.ClaimID, j.Seen), Epoch: j.Epoch, SeenSeq: j.Seen, HistoryRev: j.Revision, Recovery: r, WaitFor: wait, DeadlineMs: until, Reason: "action"}
	j.Park, err = wire.Marshal(req)
	if err != nil {
		return err
	}
	return t.checkpoint(parking)
}

func (t *turn) seal(ctx context.Context) error {
	j, d := t.j, t.state
	if d.NextIntent == "stopped" {
		t.cancelBoundDevices(ctx)
	}
	// SaveProgress already owns the acknowledged prefix. Keep the last
	// attempt (including partial output) and any still-unacknowledged
	// records. This bounds the commit independently of total history.
	first := min(int(j.ProgressThrough), max(0, len(d.Runs)-1))
	latest := slices.Clone(d.Runs[first:])
	for i, run := range latest {
		// The host saves the answer from this record.
		if response := t.response(run); response != run.Response {
			latest[i] = proto.CloneOf(run)
			latest[i].Response = response
		}
	}
	result := &v1.ModelResult{AttemptId: j.Attempt, Runs: latest, Actions: t.referencedActions(latest, d.Pending), CauseId: t.input.Plan.CauseId, ToolUsageJson: toolUsage(t.input.Recovery.Actions), ContextJson: t.contextJSON}
	if len(d.Runs) > 0 {
		last := d.Runs[len(d.Runs)-1]
		result.AttemptId = last.AttemptId
		result.OutputText, result.Reasoning = last.Response.GetContent(), last.Response.GetReasoning()
		result.FinishReason, result.Usage = last.FinishReason, last.Usage
	}
	if d.NextIntent != "finish" {
		result.FinishReason = d.NextIntent
		switch d.NextIntent {
		case "stopped", "max_steps", "deadline", "tool_call_repeat_limit", "tool_name_unresolved", "queued_message_interrupt":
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
			if j.TracePrefix != "" && len(res.Msg.SummaryJson) <= 65536 && traceSafe([]byte(res.Msg.SummaryJson)) {
				j.parkSummary = res.Msg.SummaryJson
			}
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
			j.Commit, j.SummaryJSON = nil, ack.SummaryJson
			if err = t.finalize(); err != nil {
				return err
			}
			return t.notifyEnd(ctx)
		}
	}
	if err != nil {
		var fault *connect.Error
		if !errors.As(err, &fault) || fault.Code() != connect.CodeAborted || fault.Message() != "INBOX_AHEAD" {
			return err
		}
	}
	return t.inboxAhead(ctx, true)
}

// Unseal first so the host can restore a missed decision. A crash after
// this checkpoint must still perform that reconciliation before dispatch.
func (t *turn) inboxAhead(ctx context.Context, host bool) error {
	j := t.j
	j.Commit, j.Park, j.CommitID, j.Reason, j.DeadlineMS = nil, nil, "", "", 0
	j.Reconcile = j.Reconcile || host
	if err := t.checkpoint(running); err != nil {
		return err
	}
	return t.sync(ctx)
}

func (t *turn) notifyEnd(ctx context.Context) error {
	defer t.elapsed(mNotify, time.Now())
	// The committed job holds the exact base for both final projections.
	// On a lost ACK replay their original IDs, timestamps and bytes, even
	// when the publisher has already accepted one or both of them.
	terminalJob := *t.j
	j := &terminalJob
	// Only this final delivery needs the gateway. The result is already
	// committed, and the job stays in this phase until all of it is accepted.
	if !t.pub.online() {
		t.pub.close()
		t.pub = t.relay(ctx, j)
		conn, err := t.pub.dial(ctx)
		if err != nil {
			return err
		}
		t.pub.conn = conn
	}
	if t.view == nil {
		t.view = &liveView{data: &v1.SnapshotResponse{}}
	}
	historyEntity := j.Topic
	if historyEntity == "" {
		historyEntity = j.Turn
	}
	if err := t.view.emit(ctx, t.pub, j, "history.committed", historyEntity, j.FinalRevision, map[string]any{"historyRev": j.FinalRevision, "pendingCount": j.Pending, "turnId": j.Turn}); err != nil {
		return err
	}
	if err := t.view.emit(ctx, t.pub, j, "result.available", j.Turn, j.FinalRevision, map[string]any{"operationId": j.Operation, "status": j.Reason}); err != nil {
		return err
	}
	terminal := map[string]any{"reason": j.Reason, "historyRev": j.FinalRevision}
	if j.Scope != "visitor" {
		terminal["pendingCount"] = j.Pending
	}
	return t.pub.End(ctx, j.FinalID, event(j, "agent_runtime_end", terminal, j.EventTime))
}
