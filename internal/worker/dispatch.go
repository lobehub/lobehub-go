package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

const maxSequence = 1<<53 - 1

func validID(id string) bool {
	return id != "" && len(id) <= 512 && !strings.ContainsAny(id, "\x00\r\n\t ") && strings.TrimSpace(id) == id
}

func dispatchError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errAbsent):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, errFull):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, errSuperseded):
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("STALE_EPOCH"))
	case errors.Is(err, errMismatch):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, errCorrupt):
		return connect.NewError(connect.CodeDataLoss, err)
	case errors.Is(err, errInboxAhead):
		return connect.NewError(connect.CodeAborted, err)
	default:
		return unavailable()
	}
}

func (s *Service) readyQueue() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *Service) Start(ctx context.Context, req *connect.Request[v1.StartRequest]) (*connect.Response[v1.WakeResponse], error) {
	if !s.ready.Load() {
		return nil, unavailable()
	}
	r := req.Msg
	w := r.GetWake()
	if w == nil || !validID(w.TurnId) || len(w.TurnId) > 256 || !validID(w.EventId) || w.Generation == 0 || w.Generation > maxSequence || w.AcceptedSeq > 1 || len(w.WorkspaceKey) > 256 || w.RouteVersion > maxSequence || r.Digest == "" || len(r.Digest) > 512 || r.Plan == nil || r.Plan.Generation != w.Generation {
		return nil, invalid("invalid execution plan or admission")
	}
	started := time.Now()
	err := s.store.start(ctx, w, r.Plan, r.Digest)
	s.elapsed(mWake, started)
	if err != nil {
		s.metrics.rejected.Add(1)
		return nil, dispatchError(err)
	}
	s.readyQueue()
	return connect.NewResponse(&v1.WakeResponse{AcceptedSeq: 1}), nil
}

func (s *journal) start(ctx context.Context, w *v1.WakeRequest, plan *v1.Plan, digest string) error {
	j := job{Turn: w.TurnId, Generation: w.Generation, Seen: 1, Phase: claim, WorkspaceKey: w.WorkspaceKey, RouteVersion: w.RouteVersion}
	raw, err := json.Marshal(&j)
	if err != nil {
		return err
	}
	first, err := wire.Marshal(&v1.Command{CommandId: w.EventId, Kind: "start"})
	if err != nil {
		return err
	}
	compiled, err := wire.Marshal(plan)
	if err != nil {
		return err
	}
	_, err = s.execute(ctx, j.Turn, "start", j.Generation, digest, j.Turn, raw, compiled, s.capacity, first, commandKey(w.EventId), j.WorkspaceKey)
	return err
}

func commandKey(id string) string { return "id:" + fingerprint([]byte(id)) }

// Notifications carry only a queue position. The host owns message bodies,
// authorization and merging, including the choice to start a successor.
func (s *Service) Append(ctx context.Context, req *connect.Request[v1.AppendRequest]) (*connect.Response[v1.AppendResponse], error) {
	r := req.Msg
	c := r.GetCommand()
	if !validID(r.TurnId) || r.Generation > maxSequence || r.Epoch > maxSequence || !validID(c.GetCommandId()) || len(r.Digest) > 512 {
		return nil, invalid("invalid command identity")
	}
	wake := r.Wake
	switch c.Kind {
	case "followUps":
		if c.Text != "" || c.Action != nil || c.MessageId != "" || c.Model != "" || c.Provider != "" {
			return nil, invalid("follow-up must be a notification")
		}
		wake = false
	case "parent", "instruction":
		if c.Text == "" || !validID(c.MessageId) {
			return nil, invalid("invalid parent instruction")
		}
	case "stop", "invalidate":
		wake = true
	case "expire":
		if c.Action != nil && (c.Action.GetProposal().GetCall() == nil || c.Action.Proposal.OwnerTurn != r.TurnId || c.Action.Version == 0) {
			return nil, invalid("unbound expiration")
		}
		wake = !priorRefusal(c.Action, r.TurnId)
	case "switch":
		if c.Provider == "" || c.Model == "" {
			return nil, invalid("missing route")
		}
	case "decision", "receipt":
		if c.Action.GetProposal().GetCall() == nil || !validID(c.Action.Proposal.ActionId) || c.Action.Version == 0 || c.Action.Proposal.OwnerTurn != r.TurnId {
			return nil, invalid("unbound command action")
		}
		if c.Kind == "receipt" && !validReceipt(c.Action.Proposal, c.Action.Receipt) {
			return nil, invalid("unbound receipt")
		}
		// A negative decision from another turn is available at the next
		// natural boundary. It must not wake an unrelated parked action.
		wake = c.Kind == "receipt" || !priorRefusal(c.Action, r.TurnId)
	default:
		return nil, invalid("unsupported command")
	}
	if c.Action != nil && c.Kind != "decision" && c.Kind != "receipt" && c.Kind != "expire" {
		return nil, invalid("unexpected action")
	}
	cmd := proto.CloneOf(c)
	if cmd.Kind == "decision" && cmd.Action.Status == "rejected" && cmd.Action.DecisionContent == "" {
		cmd.Action.DecisionContent = cmd.Text
	}
	cmd.Seq = 0
	cmd.AcceptedAtMs = 0
	body, err := wire.Marshal(cmd)
	if err != nil {
		return nil, invalid("invalid command")
	}
	digest := fingerprint(append(append([]byte(r.Digest), 0), body...))
	key := commandKey(c.CommandId)
	receipt, dispatchID := "", ""
	if c.Kind == "receipt" {
		// Same dispatch, possibly redelivered by a different gateway. Compare
		// immutable evidence; progress timestamps are not a second result.
		rec := c.Action.Receipt
		receipt = "receipt:" + fingerprint([]byte(rec.DispatchId))
		dispatchID = rec.DispatchId
		digest, err = receiptIdentity(c.Action)
		if err != nil {
			return nil, err
		}
	}
	value, err := s.store.execute(ctx, r.TurnId, "append", r.Generation, r.Epoch, key, digest, body, wake, c.Kind, receipt, dispatchID)
	if err != nil {
		if receipt != "" && errors.Is(err, errMismatch) {
			s.metrics.receiptConflicts.Add(1)
		}
		return nil, dispatchError(err)
	}
	res := &v1.AppendResponse{AcceptedSeq: uint64(value[1].(int64)), Duplicate: value[0] == "duplicate", Sealed: value[0] == "sealed", Phase: value[2].(string)}
	if !res.Sealed {
		generation := r.Generation
		if generation == 0 {
			generation = uint64(value[3].(int64))
		}
		j := &job{Turn: r.TurnId, Generation: generation}
		s.wakeOwner(ctx, string(j.key()), c.Kind, res.AcceptedSeq)
		if wake && res.Phase == "parked" {
			s.readyQueue()
		}
	}
	return connect.NewResponse(res), nil
}

func (s *Service) Inspect(ctx context.Context, req *connect.Request[v1.InspectRequest]) (*connect.Response[v1.InspectResponse], error) {
	q := req.Msg
	if !validID(q.TurnId) || q.AfterSeq > maxSequence || q.Limit > 512 || q.CommandId != "" && !validID(q.CommandId) {
		return nil, invalid("invalid inspection")
	}
	page, err := s.store.inspect(ctx, q)
	if err != nil {
		return nil, dispatchError(err)
	}
	return connect.NewResponse(page), nil
}

func (s *journal) inspect(ctx context.Context, q *v1.InspectRequest) (*v1.InspectResponse, error) {
	key := ""
	if q.CommandId != "" {
		key = commandKey(q.CommandId)
	}
	res, err := s.execute(ctx, q.TurnId, "inspect", q.AfterSeq, q.Limit, key, q.IncludePlan)
	if errors.Is(err, errAbsent) {
		return &v1.InspectResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	if len(res) < 15 || (len(res)-15)%3 != 0 {
		return nil, errCorrupt
	}
	page := &v1.InspectResponse{Found: true, Phase: res[1].(string), Epoch: uint64(res[2].(int64)), Generation: uint64(res[3].(int64)), AcceptedSeq: uint64(res[4].(int64)), LeaseUntilMs: res[5].(int64), WorkerId: res[6].(string), ClaimId: res[7].(string), CommitId: res[8].(string), SeenSeq: uint64(res[9].(int64)), Digest: res[10].(string), Duplicate: res[12].(int64) == 1, StopRequested: res[13].(int64) > 0}
	if q.IncludePlan && res[11] != "" {
		page.Plan = &v1.Plan{}
		if proto.Unmarshal([]byte(res[11].(string)), page.Plan) != nil {
			return nil, errCorrupt
		}
	}
	if res[14] != "" {
		page.LatestSwitch = new(v1.Command)
		if proto.Unmarshal([]byte(res[14].(string)), page.LatestSwitch) != nil || page.LatestSwitch.Kind != "switch" || page.LatestSwitch.Model == "" || page.LatestSwitch.Provider == "" {
			return nil, errCorrupt
		}
	}
	for i := 15; i < len(res); i += 3 {
		cmd := new(v1.Command)
		if proto.Unmarshal([]byte(res[i+1].(string)), cmd) != nil {
			return nil, errCorrupt
		}
		cmd.Seq, cmd.AcceptedAtMs = uint64(res[i].(int64)), res[i+2].(int64)
		page.Commands = append(page.Commands, cmd)
	}
	return page, nil
}

// Wake is an idempotent hint for already persisted work. It cannot invent
// an execution, advance its cursor or create command content.
func (s *Service) Wake(ctx context.Context, req *connect.Request[v1.WakeRequest]) (*connect.Response[v1.WakeResponse], error) {
	r := req.Msg
	if !validID(r.TurnId) || !validID(r.EventId) || r.Generation == 0 || r.Generation > maxSequence || r.AcceptedSeq == 0 || r.AcceptedSeq > maxSequence {
		return nil, invalid("invalid wake request")
	}
	res, err := s.store.execute(ctx, r.TurnId, "wake", r.Generation, r.AcceptedSeq)
	if err != nil {
		return nil, dispatchError(err)
	}
	n := uint64(res[1].(int64))
	j := &job{Turn: r.TurnId, Generation: r.Generation}
	s.wakeOwner(ctx, string(j.key()), r.Kind, n)
	s.readyQueue()
	return connect.NewResponse(&v1.WakeResponse{AcceptedSeq: n}), nil
}
