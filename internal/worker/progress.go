package worker

import (
	"context"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The Redis inbox owns ordering. Ordinary model/tool boundaries require no
// host Sync. A plan invalidation, missing decision or heartbeat does.
func (t *turn) sync(ctx context.Context) error {
	j := t.j
	if err := t.readCommands(ctx); err != nil {
		return err
	}
	if !j.Reconcile && t.nextRenewal() > 0 {
		return nil
	}
	heartbeat := t.nextRenewal() <= 0
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req := &v1.SyncRequest{TurnId: j.Turn, Epoch: j.Epoch, LastApplied: j.Seen, HistoryRev: j.Revision, Versions: t.input.Plan.Versions, WorkerId: t.store.workerID, Baseline: t.input.Baseline}
	started := time.Now()
	response, err := t.host.Sync(call, request(req, t.cfg.ServiceToken))
	t.elapsed(mSync, started)
	if err != nil {
		return err
	}
	r := response.Msg
	if r.Revoked {
		t.state.NextIntent = "stopped"
		if r.LeaseUntilMs == 0 {
			t.accessLost = connect.NewError(connect.CodePermissionDenied, errors.New("turn access revoked"))
			t.cancelBoundDevices(ctx)
			t.retire(j.priorEpoch)
			t.retire(j.Epoch)
			return t.accessLost
		}
		return nil
	}
	if err := t.rebase(r.HistoryRev); err != nil {
		return err
	}
	if r.Plan != nil {
		if err := t.replacePlan(r.Plan); err != nil {
			return err
		}
	}
	if len(r.History) > 0 {
		history := new(v1.HistoryBaseline)
		if err := proto.Unmarshal(r.History, history); err != nil || history.Digest == "" || len(history.Messages) == 0 {
			return invalid("invalid replacement history")
		}
		t.replaceHistory(history)
	}
	t.input.Plan.LeaseUntilMs = r.LeaseUntilMs
	j.Reconcile = false
	t.renewBy = started.Add(t.renewEvery())
	if heartbeat && t.state.NextIntent != "stopped" {
		if _, err := t.progress(call, &v1.SaveProgressRequest{Heartbeat: true}); err != nil {
			return err
		}
	}
	// Reconcile writes which had committed in the host before a crash interrupted
	// their Redis notification. Already accepted commands retain their cursor.
	for _, cmd := range r.Commands {
		if cmd == nil || cmd.CommandId == "" {
			return invalid("empty repair command")
		}
		if cmd.Seq > 0 && cmd.Seq <= j.Seen {
			continue
		}
		inspected, err := t.store.inspect(call, &v1.InspectRequest{TurnId: j.Turn, CommandId: cmd.CommandId})
		if err != nil {
			return err
		}
		if inspected.Duplicate {
			continue
		}
		if _, err = t.Append(call, connect.NewRequest(&v1.AppendRequest{TurnId: j.Turn, Epoch: j.Epoch, Generation: j.Generation, Command: cmd, Wake: true})); err != nil {
			return err
		}
	}
	return t.readCommands(ctx)
}

// rebase follows a revision the host reported while it still authorizes this
// turn. Edits made after admission belong to the next turn: this one keeps the
// history it started from and only fences its later writes with the new number.
func (t *turn) rebase(revision uint64) error {
	j := t.j
	if revision < j.Revision {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("stale history"))
	}
	if revision == j.Revision {
		return nil
	}
	j.Revision, t.input.HistoryRev, t.state.HistoryRev = revision, revision, revision
	if t.view != nil {
		t.view.mu.Lock()
		t.view.data.HistoryRev = revision
		t.view.mu.Unlock()
	}
	return nil
}

func (t *turn) readCommands(ctx context.Context) error {
	j := t.j
	for {
		page, err := t.store.inspect(ctx, &v1.InspectRequest{TurnId: j.Turn, AfterSeq: j.Seen, Limit: 128})
		if err != nil {
			return err
		}
		if !page.Found || page.Epoch != j.Epoch || page.ClaimId != j.ClaimID || page.WorkerId != t.store.workerID || page.Generation != j.Generation {
			return errSuperseded
		}
		if len(page.Commands) == 0 {
			if page.AcceptedSeq != j.Seen {
				return errCorrupt
			}
			return nil
		}
		for _, cmd := range page.Commands {
			if cmd.Seq != j.Seen+1 {
				return errCorrupt
			}
			if a := cmd.Action; a != nil {
				p := a.Proposal
				if p.GetCall() == nil || p.OwnerTurn != j.Turn || a.Version == 0 {
					return invalid("action belongs to another turn")
				}
				if index, ok := t.actionIndex[p.ActionId]; ok {
					prior := t.input.Recovery.Actions[index]
					if prior.Proposal.DispatchId != p.DispatchId || prior.Proposal.OriginTurn != p.OriginTurn || !proto.Equal(prior.Proposal.Call, p.Call) {
						return invalid("action identity changed")
					}
				}
				if cmd.Kind == "receipt" {
					if err := t.persistReceipt(ctx, a); err != nil {
						return err
					}
				}
			}
			if err := t.apply([]*v1.Command{cmd}, cmd.Seq); err != nil {
				return err
			}
			if t.view != nil && t.pub != nil {
				if cmd.Action != nil {
					t.view.action(ctx, t.pub, j, cmd.Action)
				}
				t.view.emit(ctx, t.pub, j, "command.applied", cmd.CommandId, cmd.Seq, map[string]any{"commandId": cmd.CommandId, "kind": cmd.Kind, "seq": cmd.Seq})
			}
		}
		if j.Seen == page.AcceptedSeq {
			return nil
		}
	}
}

func priorRefusal(a *v1.Action, turn string) bool {
	switch a.GetStatus() {
	case "rejected", "expired", "cancelled":
		return a.GetProposal().GetOriginTurn() != turn
	}
	return false
}

func (t *turn) markAction(a *v1.Action) {
	if t.state.NextIntent == "stopped" || a == nil {
		return
	}
	id := a.Proposal.ActionId
	if idx, ok := t.actionIndex[id]; ok && a.Version < t.input.Recovery.Actions[idx].Version || t.delivered[id] >= a.Version {
		return
	}
	// A refusal from an earlier turn informs the next model, but does
	// not initiate a fresh request after an otherwise complete answer.
	if priorRefusal(a, t.j.Turn) && (t.j.Phase == dispatched || t.state.NextIntent == "finish") {
		return
	}
	t.actionChange = true
	if t.state.NextIntent == "finish" {
		t.state.NextIntent = "actions"
	}
}

func (t *turn) progress(ctx context.Context, q *v1.SaveProgressRequest) (*v1.SaveProgressResponse, error) {
	q.TurnId, q.Epoch, q.HistoryRev = t.j.Turn, t.j.Epoch, t.j.Revision
	q.Versions = t.input.Plan.Versions
	if !q.Heartbeat {
		q.Actions = t.referencedActions([]*v1.RunRecord{q.Run}, nil)
		q.ContextJson = t.contextJSON
	}
	response, err := t.host.SaveProgress(ctx, request(q, t.cfg.ServiceToken))
	if err != nil {
		return nil, err
	}
	if err := t.rebase(response.Msg.HistoryRev); err != nil {
		return nil, err
	}
	if q.Run != nil {
		t.j.ProgressThrough = max(t.j.ProgressThrough, q.Run.IterationNo)
	}
	return response.Msg, nil
}

func (t *turn) savePrevious(ctx context.Context) error {
	if n := len(t.state.Runs); n > 0 && uint32(n) > t.j.ProgressThrough {
		run := t.state.Runs[n-1]
		if _, err := t.progress(ctx, &v1.SaveProgressRequest{RegistrationId: "run-" + run.AttemptId, Run: run}); err != nil {
			return err
		}
	}
	return nil
}

// Save the complete exchange before the host creates its pending cards.
// RequestApproval is idempotent against the same registration, including
// after a lost response; no static tool hint can authorize a real call.
func (t *turn) registerGroup(ctx context.Context, q *v1.RegisterRequest, run *v1.RunRecord) ([]*v1.Action, error) {
	if err := t.store.propose(ctx, t.j, q); err != nil {
		return nil, err
	}
	if run != nil {
		run = proto.CloneOf(run)
		run.ActionIds = make([]string, len(q.Proposals))
		for i, p := range q.Proposals {
			run.ActionIds[i] = p.ActionId
		}
	}
	progress, err := t.progress(ctx, &v1.SaveProgressRequest{RegistrationId: q.RegistrationId, Proposals: q.Proposals, Run: run})
	if err != nil {
		return nil, err
	}
	actions := progress.Actions
	if len(actions) != len(q.Proposals) {
		return nil, errors.New("host did not confirm the group")
	}
	pending := false
	for i, a := range actions {
		if !proto.Equal(a.GetProposal(), q.Proposals[i]) || a.Version == 0 {
			return nil, invalid("registered action mismatch")
		}
		if a.Status == "pending" {
			pending = true
		}
	}
	if pending {
		response, err := t.actions.RequestApproval(ctx, request(q, t.cfg.ServiceToken))
		if err != nil {
			return nil, err
		}
		if len(response.Msg.Actions) != len(actions) {
			return nil, errors.New("host did not confirm approval request")
		}
		for i, a := range response.Msg.Actions {
			if !proto.Equal(a.GetProposal(), q.Proposals[i]) || a.Version < actions[i].Version {
				return nil, invalid("approval action mismatch")
			}
		}
		actions = response.Msg.Actions
	}
	return actions, nil
}

func (t *turn) shouldAdopt() bool {
	if t.state.NextIntent != "finish" || t.j.Closed {
		return false
	}
	return t.j.FollowUps || t.j.AdoptIteration != 0 || t.input.Plan.Budget.ParentTurn != "" && t.j.AdoptedThrough <= uint32(len(t.state.Runs))
}

// Freeze the adoption identity before the RPC. Even if another notification
// arrives while this response is lost, the original user row is recovered
// first using exactly the same iteration and sequence.
func (t *turn) adopt(ctx context.Context) error {
	j := t.j
	if j.AdoptIteration == 0 {
		j.AdoptIteration, j.AdoptSeq = uint32(len(t.state.Runs)+1), j.Seen
		if err := t.checkpoint(running); err != nil {
			return err
		}
	}
	if err := t.savePrevious(ctx); err != nil {
		return err
	}
	response, err := t.host.AdoptFollowUps(ctx, request(&v1.AdoptFollowUpsRequest{TurnId: j.Turn, Epoch: j.Epoch, IterationNo: j.AdoptIteration, SeenSeq: j.AdoptSeq}, t.cfg.ServiceToken))
	if err != nil {
		return err
	}
	r := response.Msg
	if r.Interrupt && len(r.Messages) > 0 {
		return invalid("ambiguous follow-up disposition")
	}
	// A follow-up may arrive alongside a refusal during a final answer.
	// The follow-up authorizes the next request. Include the intervening
	// decision once, before the newly adopted message.
	if len(r.Messages) > 0 {
		for _, a := range t.input.Recovery.Actions {
			if priorRefusal(a, j.Turn) && t.delivered[a.Proposal.ActionId] < a.Version {
				m := t.actionNotification(a)
				t.state.Pending = append(t.state.Pending, m)
				t.observeMessages([]*v1.ModelMessage{m})
			}
		}
	}
	for _, m := range r.Messages {
		if m.GetRole() != "user" || m.Id == "" {
			return invalid("invalid follow-up")
		}
		if j.AdoptedIDs == nil {
			j.AdoptedIDs = map[string]bool{}
		}
		if !j.AdoptedIDs[m.Id] {
			t.state.Pending = append(t.state.Pending, m)
			j.AdoptedIDs[m.Id] = true
		}
	}
	if len(r.Messages) > 0 {
		t.state.NextIntent = "model"
	}
	if r.Interrupt {
		t.state.NextIntent = "queued_message_interrupt"
	}
	j.FollowUps = j.FollowUpSeq > j.AdoptSeq
	j.AdoptedThrough = j.AdoptIteration
	j.AdoptIteration, j.AdoptSeq = 0, 0
	return t.checkpoint(running)
}

func (j *job) adopted(inputs []*v1.ModelMessage) []*v1.ModelMessage {
	var out []*v1.ModelMessage
	for _, m := range inputs {
		if j.AdoptedIDs[m.Id] {
			out = append(out, m)
		}
	}
	return out
}

func (s *journal) propose(ctx context.Context, j *job, q *v1.RegisterRequest) error {
	// Epoch and worker credentials change on takeover. Only the stable
	// registration ID and immutable proposals belong in the dispatch proof.
	body, err := wire.Marshal(&v1.RegisterRequest{RegistrationId: q.RegistrationId, Proposals: q.Proposals})
	if err != nil {
		return err
	}
	_, err = s.execute(ctx, j.Turn, "reserve", j.token, j.Epoch, "proposals:"+q.RegistrationId, body)
	return err
}

// Bind only the actions used at this position. A long turn must not upload
// every earlier tool output again whenever it persists another iteration.
func (t *turn) referencedActions(runs []*v1.RunRecord, pending []*v1.ModelMessage) []*v1.Action {
	var actions []*v1.Action
	seen := map[string]bool{}
	add := func(id string) {
		idx, ok := t.actionIndex[id]
		if !ok || seen[id] {
			return
		}
		seen[id] = true
		actions = append(actions, t.input.Recovery.Actions[idx])
	}
	addMessages := func(messages []*v1.ModelMessage) {
		for _, m := range messages {
			if m.Role != "tool" && m.Name == "" {
				continue
			}
			id, _, ok := strings.Cut(m.Id, "/")
			if ok {
				add(id)
			}
		}
	}
	for _, r := range runs {
		addMessages(r.GetInputs())
		for _, id := range r.GetActionIds() {
			add(id)
		}
	}
	addMessages(pending)
	return actions
}
