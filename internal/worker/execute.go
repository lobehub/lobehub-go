package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

const (
	maxOutputBytes = 4 << 20
	maxChunkBytes  = 16 << 10
)

func (s *Service) open(ctx context.Context, j *job) (*gateway.Publisher, error) {
	defer s.elapsed(mGateway, time.Now())
	return gateway.Open(ctx, s.cfg.GatewayURL, s.cfg.GatewayToken, j.registration())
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

// Each persisted phase is a recovery boundary. Only claim may initiate an
// attempt. In particular, a lost Commit response must not lead back to Acquire.
func (s *Service) advance(ctx context.Context, j *job) error {
	if j.Extended {
		return s.executePlan(ctx, j, nil)
	}
	var pub *gateway.Publisher
	defer func() {
		if pub != nil {
			_ = pub.Close()
		}
	}()
	switch j.Phase {
	case claim:
		started := time.Now()
		workerStart := started.UnixMilli()
		res, err := s.host.Acquire(ctx, request(&v1.AcquireRequest{TurnId: j.Turn, ClaimId: j.ClaimID, WorkerId: s.store.workerID, Generation: j.Generation, Capabilities: s.advertised(ctx), CheckpointStoreId: s.storeID(), WorkerStartedAtMs: &workerStart}, s.cfg.ServiceToken))
		s.elapsed(mAcquire, started)
		if err != nil {
			return err
		}
		turn := res.Msg
		if turn.Settled {
			return nil
		}
		if turn.TurnId != j.Turn || turn.Epoch == 0 || turn.AcceptedSeq < j.Seen || turn.OperationId == "" || turn.UserId == "" || turn.AssistantMessageId == "" || turn.UserMessageId == "" {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("incomplete or stale acquisition"))
		}
		j.Operation, j.User, j.Topic, j.Agent = turn.OperationId, turn.UserId, turn.TopicId, turn.AgentId
		j.Seen, j.Epoch, j.Revision = turn.AcceptedSeq, turn.Epoch, turn.HistoryRev
		j.Attempt = "attempt-" + j.ClaimID
		if turn.Plan != nil {
			j.SharedID = s.storeID()
			return s.executePlan(ctx, j, turn)
		}
		pub, err = s.open(ctx, j)
		if err != nil {
			return err
		}
		if j.EventTime == 0 {
			j.EventTime = time.Now().UnixMilli()
			// A crash after sending start but before marking dispatch must
			// reproduce the same bytes for the same event ID.
			if err = s.store.update(j, 0); err != nil {
				return err
			}
		}
		start := event(j, "stream_start", map[string]any{
			"attemptId": j.Attempt, "assistantMessage": map[string]any{"id": turn.AssistantMessageId, "role": "assistant", "parentId": turn.UserMessageId, "model": turn.Model, "provider": turn.Provider, "createdAt": j.EventTime},
		}, j.EventTime)
		if err = pub.Publish(ctx, j.Attempt+"-start", start); err != nil {
			return err
		}
		j.Phase = dispatched
		j.Retries = 0
		if err = s.store.update(j, 0); err != nil {
			return err
		}
		result := s.cancellableStream(ctx, j, turn, pub)
		if err = s.prepareCommit(j, result); err != nil {
			return err
		}
		// Only the committed turn is authoritative. A missed streaming event cannot
		// cause a provider retry or lose a paid result.
		if err = pub.Publish(ctx, j.Attempt+"-stream-end", event(j, "stream_end", map[string]any{"attemptId": j.Attempt, "messageId": turn.AssistantMessageId, "finishReason": result.FinishReason}, time.Now().UnixMilli())); err != nil {
			_ = pub.Close()
			pub = nil
		}
	case dispatched:
		// The previous process died after dispatch became possible. A missing
		// receipt is not evidence that the provider didn't perform the call.
		if err := s.prepareCommit(j, &v1.ModelResult{AttemptId: j.Attempt, ErrorMessage: "Provider result unavailable after worker restart", FinishReason: "interrupted"}); err != nil {
			return err
		}
	case committing, notifying:
	default:
		return errors.New("unknown journal phase")
	}
	if j.Phase == committing {
		msg := &v1.CommitRequest{}
		if err := proto.Unmarshal(j.Commit, msg); err != nil {
			return err
		}
		reply, err := s.host.Commit(ctx, request(msg, s.cfg.ServiceToken))
		if err != nil {
			return err
		}
		if reply.Msg.FinalEventId == "" {
			return errors.New("no final event id")
		}
		j.FinalID = reply.Msg.FinalEventId
		j.EventTime = time.Now().UnixMilli()
		j.Phase = notifying
		j.Commit = nil
		j.Retries = 0
		if err = s.store.update(j, 0); err != nil {
			return err
		}
	}
	if pub == nil {
		var err error
		pub, err = s.open(ctx, j)
		if err != nil {
			return err
		}
	}
	terminal := event(j, "agent_runtime_end", map[string]any{"reason": j.Reason}, j.EventTime)
	if err := pub.End(ctx, j.FinalID, terminal); err != nil {
		return err
	}
	slog.Info("turn committed", "operation", j.Operation, "outcome", j.Reason)
	return nil
}

func (s *Service) prepareCommit(j *job, result *v1.ModelResult) error {
	if err := stageCommit(j, result); err != nil {
		return err
	}
	return s.store.update(j, 0)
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
	// Commit is the only durable record guaranteed to reach the host if
	// this worker disappears before the independent TraceService.Seal.
	// The digest binds the producer assertion to this exact result.
	result.TraceSealStatus = ""
	if j.Extended && !j.MissingCheckpoint && !j.TraceIncomplete && j.TraceSeq > 0 && result.TraceSeq == j.TraceSeq {
		result.TraceSealStatus = j.Reason
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(result)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(wire)
	commitID := "commit-" + j.ClaimID
	if j.Extended {
		commitID = fmt.Sprintf("%s-%d", commitID, j.Seen)
	}
	msg := &v1.CommitRequest{
		TurnId: j.Turn, CommitId: commitID, Epoch: j.Epoch, HistoryRev: j.Revision, SeenSeq: j.Seen, Digest: digest[:],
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

func (s *Service) stream(ctx context.Context, j *job, turn *v1.AcquireResponse, pub *gateway.Publisher) *v1.ModelResult {
	input := &v1.StreamModelRequest{
		TurnId: j.Turn, Epoch: j.Epoch, AttemptId: j.Attempt, Model: turn.Model, Provider: turn.Provider, Messages: turn.Messages, SystemRole: turn.SystemRole,
	}
	out := &v1.ModelResult{AttemptId: j.Attempt, ErrorMessage: "Model stream interrupted", FinishReason: "interrupted"}
	stream, err := s.adapter.StreamModel(ctx, request(input, s.cfg.ServiceToken))
	if err != nil {
		return out
	}
	defer stream.Close()
	var text, reasoning strings.Builder
	var seq, chunk uint64
	var last time.Time
	sent := 0
	live := true
	flush := func() {
		for live && sent < text.Len() {
			end := min(sent+maxChunkBytes, text.Len())
			for end < text.Len() && !utf8.RuneStart(text.String()[end]) {
				end--
			}
			delta := text.String()[sent:end]
			chunk++
			raw := event(j, "stream_chunk", map[string]any{"attemptId": j.Attempt, "textOffset": sent, "chunkType": "text", "content": delta, "messageId": turn.AssistantMessageId}, time.Now().UnixMilli())
			if err := pub.Publish(ctx, fmt.Sprintf("%s-c%d", j.Attempt, chunk), raw); err != nil {
				live = false
			}
			sent = end
			last = time.Now()
		}
	}
	for stream.Receive() {
		msg := stream.Msg()
		if msg.Seq != seq+1 || msg.AttemptId != j.Attempt {
			out.ErrorMessage = "Model stream sequence mismatch"
			break
		}
		seq = msg.Seq
		if text.Len()+reasoning.Len()+len(msg.TextDelta)+len(msg.ReasoningDelta) > maxOutputBytes {
			out.ErrorMessage = "Model output exceeded worker limit"
			out.FinishReason = "error"
			break
		}
		text.WriteString(msg.TextDelta)
		reasoning.WriteString(msg.ReasoningDelta)
		if msg.Usage != nil {
			out.Usage = msg.Usage
		}
		if time.Since(last) >= 24*time.Millisecond || text.Len()-sent >= maxChunkBytes {
			flush()
		}
		if msg.ErrorMessage != "" {
			out.ErrorMessage = "Model request failed"
			out.FinishReason = "error"
			break
		}
		if msg.Complete {
			out.ErrorMessage = ""
			out.FinishReason = msg.FinishReason
			break
		}
	}
	flush()
	out.OutputText = text.String()
	out.Reasoning = reasoning.String()
	return out
}
