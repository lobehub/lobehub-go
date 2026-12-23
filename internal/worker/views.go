package worker

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
	compiler "github.com/lobehub/lobehub-go/internal/plan"
	"google.golang.org/protobuf/proto"
)

const protocol = "lobehub.loop.v1"

func features() []string {
	return []string{"turn.v1", "sync.v1", "park.v1", "actions.v1", "tools.v1", "view.v1", "trace.v1", signalTraceFeature, "context.v1", "switch.v1", "device.v1", "visitor.v1", "preview.v1", "child.v1", "code.v1", deviceMCPFeature, deviceSkillFeature, delegatedFeature, workspaceDeviceFeature, deviceDirectoryFeature, compiler.ToolAnchorFeature, compactionFeature}
}

func (s *Service) advertised(ctx context.Context) []string {
	return s.capabilities()
}

func (s *Service) Capabilities(ctx context.Context, r *connect.Request[v1.CapabilitiesRequest]) (*connect.Response[v1.CapabilitiesResponse], error) {
	if !s.ready.Load() || s.store.db.Ping(ctx).Err() != nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("worker draining"))
	}
	if r.Msg.Protocol != protocol || len(r.Msg.Required) > 128 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unsupported protocol"))
	}
	route, err := s.gatewayRoute(ctx)
	if err != nil {
		return nil, err
	}
	result := &v1.CapabilitiesResponse{Gateway: route, Supported: s.advertised(ctx), Version: 1, Protocol: protocol}
	if route.DeviceAuthority == "disabled" {
		result.Supported = slices.DeleteFunc(result.Supported, func(f string) bool {
			return f == "device.v1" || f == "hetero.v1" || f == deviceDirectoryFeature || f == workspaceDeviceFeature || f == deviceMCPFeature || f == deviceSkillFeature
		})
	}
	for _, flag := range r.Msg.Required {
		if !slices.Contains(result.Supported, flag) {
			result.Missing = append(result.Missing, flag)
		}
	}
	return connect.NewResponse(result), nil
}

// The live view has no provider requests, credentials, worker grants or tool
// evidence. Authorization for a given scope is checked at the host first.
type liveView struct {
	mu              sync.RWMutex
	user, workspace string
	visitor         string
	publicSeq       uint64
	data            *v1.SnapshotResponse
}

func (s *Service) GetSnapshot(ctx context.Context, r *connect.Request[v1.SnapshotRequest]) (*connect.Response[v1.SnapshotResponse], error) {
	q := r.Msg
	if q.OperationId == "" || q.UserId == "" || q.Scope == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("missing scope"))
	}
	if q.WorkerId != "" && (s.store == nil || q.WorkerId != s.store.workerID) {
		if v := s.requestPeerView(ctx, q); v != nil {
			return connect.NewResponse(v), nil
		}
		return connect.NewResponse(unavailableView(q)), nil
	}
	return connect.NewResponse(s.localView(q, 0)), nil
}

func unavailableView(q *v1.SnapshotRequest) *v1.SnapshotResponse {
	return &v1.SnapshotResponse{OperationId: q.OperationId, Scope: q.Scope, Invalidated: true}
}

func (s *Service) localView(q *v1.SnapshotRequest, maxBytes int) *v1.SnapshotResponse {
	invalid := unavailableView(q)
	raw, ok := s.views.Load(q.OperationId)
	if !ok {
		return invalid
	}
	v := raw.(*liveView)
	v.mu.RLock()
	defer v.mu.RUnlock()
	d := v.data
	if v.workspace != q.WorkspaceId || q.Generation != d.Generation || q.HistoryRev != d.HistoryRev || q.Epoch != d.Epoch {
		return invalid
	}
	if v.visitor != "" || q.Scope == "workspace" {
		// The host has already verified current membership or share access.
		// Restricted observers never read a clone of the owner's state.
		allowed := v.visitor != "" && q.Scope == "visitor" && v.visitor == q.UserId ||
			v.visitor == "" && q.Scope == "workspace" && q.WorkspaceId != ""
		if !allowed || q.ViewSeq > v.publicSeq {
			return invalid
		}
		return &v1.SnapshotResponse{OperationId: d.OperationId, Scope: q.Scope, Epoch: d.Epoch, Generation: d.Generation,
			HistoryRev: d.HistoryRev, ViewSeq: v.publicSeq, Status: d.Status}
	}
	if v.user != q.UserId || d.Scope != q.Scope || q.ViewSeq > d.ViewSeq {
		return invalid
	}
	// Avoid allocating an oversized copy on behalf of a peer.
	if maxBytes > 0 && proto.Size(d) > maxBytes {
		return invalid
	}
	return proto.CloneOf(d)
}

func (s *Service) newView(j *job) *liveView {
	v := &liveView{user: j.User, workspace: j.Workspace, data: &v1.SnapshotResponse{OperationId: j.Operation, Scope: "owner", Generation: j.Generation, Epoch: j.Epoch, HistoryRev: j.Revision, ViewSeq: j.ViewSeq, Status: "running", MessageId: j.Assistant}}
	if j.Scope == "visitor" {
		v.visitor = j.Viewer
	}
	v.publicSeq = j.PublicSeq
	s.views.Store(j.Operation, v)
	return v
}

func (v *liveView) text(attempt, text string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.data.AttemptId = attempt
	v.data.Text = text
}

// Resume above frames accepted after the last local checkpoint. A process
// crash can lose the most recent worker-side sequence. The opening ACK is
// scoped to this publisher and epoch, never to a different execution.
func (t *turn) resumeViews() {
	if !t.pub.online() {
		return
	}
	owner, public := t.pub.conn.ViewCursors()
	t.view.mu.Lock()
	defer t.view.mu.Unlock()
	t.j.ViewSeq = max(t.j.ViewSeq, owner)
	t.j.PublicSeq = max(t.j.PublicSeq, public)
	t.view.data.ViewSeq, t.view.publicSeq = t.j.ViewSeq, t.j.PublicSeq
}

func (v *liveView) emit(ctx context.Context, pub publisher, j *job, kind, entity string, version uint64, payload any) error {
	scope := ""
	if j.Scope == "visitor" {
		scope = "visitor"
	} else if j.Workspace != "" {
		scope = "workspace"
	}
	if scope != "" {
		var restricted any
		switch kind {
		case "turn.updated", "result.available":
			if data, ok := payload.(map[string]any); ok {
				restricted = map[string]any{"status": data["status"]}
			}
		case "history.committed":
			restricted = map[string]any{"historyRev": j.FinalRevision}
		case "action.updated":
			// A visitor answers their own calls on the message itself. Say that
			// the transcript changed, never which call or how.
			if scope == "visitor" {
				kind, restricted = "turn.updated", map[string]any{"status": v.currentStatus()}
			}
		}
		if restricted != nil {
			v.mu.Lock()
			j.PublicSeq++
			v.publicSeq = j.PublicSeq
			v.mu.Unlock()
			if err := emitScope(ctx, pub, j, scope, j.PublicSeq, kind, j.Turn, j.PublicSeq, restricted); err != nil {
				return err
			}
		}
	}
	if scope == "visitor" {
		return nil
	}
	v.mu.Lock()
	j.ViewSeq++
	v.data.ViewSeq = j.ViewSeq
	v.mu.Unlock()
	return emitScope(ctx, pub, j, "owner", j.ViewSeq, kind, entity, version, payload)
}

func emitScope(ctx context.Context, pub publisher, j *job, scope string, seq uint64, kind, entity string, version uint64, payload any) error {
	if pub == nil {
		return nil
	}
	key := fmt.Sprintf("v-%s-%s-%d-%d", scope, j.ClaimID, j.Epoch, seq)
	body := map[string]any{"scope": scope, "turn": j.Turn, "generation": j.Generation, "epoch": j.Epoch, "viewSeq": seq, "eventId": key, "baseRev": j.Revision, "entity": entity, "entityVersion": version, "kind": kind, "payload": payload}
	at := time.Now().UnixMilli()
	if j.Phase == notifying {
		at = j.EventTime
	}
	return pub.Publish(ctx, key, event(j, "loop_view", body, at))
}

func (v *liveView) currentStatus() string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.data.Status
}

func (v *liveView) status(ctx context.Context, pub publisher, j *job, status string) {
	v.mu.Lock()
	v.data.Status = status
	v.mu.Unlock()
	v.emit(ctx, pub, j, "turn.updated", j.Turn, j.ViewSeq+1, map[string]any{"status": status, "turnId": j.Turn, "operationId": j.Operation, "generation": j.Generation, "assistantMessageId": j.Assistant})
}

func (v *liveView) action(ctx context.Context, pub publisher, j *job, a *v1.Action) {
	if a.GetProposal().GetCall() == nil {
		return
	}
	proposal := a.Proposal
	call := proposal.Call
	// The outer launch carries a private session and prompt. The host
	// projects the CLI's persisted messages and tool calls separately.
	if call.Name == device.DelegatedTool && call.Id == device.DelegatedCallID(j.Turn) {
		return
	}
	v.mu.Lock()
	item := proto.CloneOf(a)
	if item.Receipt != nil {
		item.Receipt.EvidenceRef = ""
	}
	item.Proposal.Call.Signature = ""
	item.Proposal.DispatchId = ""
	item.Proposal.DeviceOwnerId = ""
	i := slices.IndexFunc(v.data.Actions, func(old *v1.Action) bool { return old.Proposal.ActionId == proposal.ActionId })
	if i < 0 {
		v.data.Actions = append(v.data.Actions, item)
	} else if v.data.Actions[i].Version <= item.Version {
		v.data.Actions[i] = item
	} else {
		v.mu.Unlock()
		return
	}
	v.mu.Unlock()
	status := a.Status
	if status == "limited" {
		status = "rejected"
	}
	data := map[string]any{"actionId": proposal.ActionId, "callId": call.Id, "name": call.Name, "arguments": call.ArgumentsJson, "version": a.Version, "argsDigest": hex.EncodeToString(proposal.ArgsDigest), "executor": a.Executor, "target": proposal.Target, "status": status, "deadlineMs": proposal.DeadlineMs}
	if result := a.GetReceipt().GetResultJson(); result != "" && json.Valid([]byte(result)) {
		data["result"] = json.RawMessage(result)
	}
	v.emit(ctx, pub, j, "action.updated", proposal.ActionId, a.Version, data)
}
