package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

const (
	maxOutputBytes = 4 << 20
	maxChunkBytes  = 16 << 10
)

func (s *Service) publisher(ctx context.Context, reg gateway.Init) (*gateway.Publisher, error) {
	defer s.elapsed(mGateway, time.Now())
	return gateway.Open(ctx, s.cfg.GatewayURL, s.cfg.GatewayToken, reg)
}

func (j *job) registration() gateway.Init {
	if j.Scope == "visitor" {
		return gateway.Init{
			AgentAuthority: j.AgentAuthority,
			OperationID:    j.Operation, StreamID: j.ClaimID, Epoch: j.Epoch, UserID: j.Viewer, Scope: "visitor", RouteVersion: j.RouteVersion,
		}
	}
	reg := gateway.Init{
		AgentAuthority: j.AgentAuthority,
		OperationID:    j.Operation, StreamID: j.ClaimID, Epoch: j.Epoch, UserID: j.User, TopicID: j.Topic, AgentID: j.Agent,
		RouteVersion: j.RouteVersion,
	}
	// Re-open with the admitted base revision, including after a terminal
	// acknowledgement was lost. FinalRevision is the result of this turn.
	if j.OriginActionID != "" {
		reg.OriginActionID, reg.HistoryRev = j.OriginActionID, j.Revision
	}
	return reg
}

func event(j *job, kind string, data any, at int64) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{"type": kind, "data": data, "operationId": j.Operation, "stepIndex": 0, "timestamp": at})
	return raw
}

// The Redis lease and owner identity already exist when the host authorizes
// this epoch. An immutable Park/Commit or terminal delivery bypasses Acquire.
func (s *Service) advance(ctx context.Context, j *job) error {
	if !j.acquire {
		if j.Phase != parking && j.Phase != committing && j.Phase != notifying {
			return errCorrupt
		}
		return s.executePlan(ctx, j, nil)
	}
	started := time.Now()
	workerStart := started.UnixMilli()
	res, err := s.host.Acquire(ctx, request(&v1.AcquireRequest{TurnId: j.Turn, ClaimId: j.ClaimID, Epoch: j.Epoch, WorkerId: s.store.workerID, Generation: j.Generation, Capabilities: s.advertised(ctx), CheckpointStoreId: s.storeID(), WorkerStartedAtMs: &workerStart}, s.cfg.ServiceToken))
	s.elapsed(mAcquire, started)
	if err != nil {
		return err
	}
	in := res.Msg
	if in.Settled {
		return nil
	}
	if in.TurnId != j.Turn || in.Epoch != j.Epoch || in.OperationId == "" || in.UserId == "" || in.AssistantMessageId == "" || in.UserMessageId == "" || in.Plan == nil {
		return invalid("incomplete or stale acquisition")
	}
	if j.RecordRevision > 0 && (j.Operation != in.OperationId || j.User != in.UserId || j.Topic != in.TopicId || j.Agent != in.AgentId ||
		j.Workspace != in.GetWorkspaceId() || j.Viewer != in.GetViewerUserId() || j.Scope != in.ViewScope || j.Source != in.UserMessageId) {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("acquisition scope changed"))
	}
	j.Operation, j.User, j.Topic, j.Agent = in.OperationId, in.UserId, in.TopicId, in.AgentId
	j.SharedID = s.storeID()
	if j.RecordRevision == 0 {
		j.Revision = in.HistoryRev
	}
	return s.executePlan(ctx, j, in)
}

// Construct the immutable Commit without a database write. A multi-step
// turn includes this request and its recovery delta in the same transaction.
func stageCommit(j *job, result *v1.ModelResult) error {
	j.Reason = "done"
	if result.ErrorMessage != "" {
		j.Reason = "error"
	}
	if result.FinishReason == "interrupted" || result.FinishReason == "stopped" {
		j.Reason = "interrupted"
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(result)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(wire)
	j.CommitID = fmt.Sprintf("commit-%s-%d", j.ClaimID, j.Seen)
	msg := &v1.CommitRequest{
		TurnId: j.Turn, CommitId: j.CommitID, Epoch: j.Epoch, HistoryRev: j.Revision, SeenSeq: j.Seen, Digest: digest[:],
		Delta: &v1.CommitRequest_Result{Result: result},
	}
	j.Commit, err = proto.Marshal(msg)
	if err != nil {
		return err
	}
	j.Phase = committing
	j.Retries = 0
	return nil
}
