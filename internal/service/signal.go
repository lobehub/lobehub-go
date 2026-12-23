package service

import (
	"context"
	"encoding/json"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/engine"
	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/ledger"
)

func (s *Service) Signal(ctx context.Context, r *connect.Request[loopv1.SignalRequest]) (*connect.Response[loopv1.SignalResponse], error) {
	out, err := s.send(ctx, r.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(out), nil
}

func (s *Service) send(ctx context.Context, m *loopv1.SignalRequest) (*loopv1.SignalResponse, error) {
	signal, err := read(m)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	var receipt ledger.Receipt
	for end := time.Now().Add(s.closing); ; {
		if receipt, err = s.Ledger.Signal(ctx, signal); err != nil {
			return nil, s.failed(ctx, "the signal could not be stored", err)
		}
		// The result of the turn is being stored. After that its conversation
		// is free for the next turn.
		if receipt.Status != ledger.Closing {
			break
		}
		if time.Now().After(end) {
			return nil, refuse(connect.CodeUnavailable, "the turn is about to end")
		}
		if err = pause(ctx, 50*time.Millisecond); err != nil {
			return nil, err
		}
	}
	out := &loopv1.SignalResponse{AcceptedSeq: receipt.Seq}
	switch receipt.Status {
	case ledger.Accepted:
		out.Status = loopv1.SignalStatus_SIGNAL_STATUS_ACCEPTED
	case ledger.Duplicate:
		out.Status = loopv1.SignalStatus_SIGNAL_STATUS_DUPLICATE
	case ledger.Full:
		out.Status = loopv1.SignalStatus_SIGNAL_STATUS_FULL
	case ledger.Ended:
		out.Status = loopv1.SignalStatus_SIGNAL_STATUS_TURN_ENDED
	case ledger.Conflict:
		out.Status = loopv1.SignalStatus_SIGNAL_STATUS_CONFLICT
		found, _ := json.Marshal(map[string]string{"conflict": receipt.Detail})
		out.CurrentJson = string(found)
	case ledger.Missing:
		return nil, refuse(connect.CodeNotFound, "no execution state exists for the turn")
	}
	if signal.Kind == ledger.Result && receipt.Status == ledger.Ended {
		// The host replaces this text by the result.
		found, _ := json.Marshal(map[string]string{"content": engine.UnknownOutcome})
		out.CurrentJson = string(found)
	}
	if signal.Kind == ledger.Claiming && receipt.Status != ledger.Conflict {
		out.Grant = receipt.Detail
	}
	if signal.Kind == ledger.External && (receipt.Status == ledger.Accepted || receipt.Status == ledger.Duplicate) {
		view, err := s.Ledger.Inspect(ctx, signal.Turn)
		if err != nil {
			return nil, s.failed(ctx, "the turn could not be read", err)
		}
		if view != nil {
			out.Steers, err = steers(view)
			if err != nil {
				return nil, s.failed(ctx, "a steer could not be read", err)
			}
		}
	}
	return out, nil
}

func steers(view *ledger.View) (out []*loopv1.Steer, err error) {
	for _, one := range view.Steers {
		m := &loopv1.SignalRequest{}
		if err = proto.Unmarshal(one.Body, m); err != nil {
			return nil, err
		}
		if steer := m.GetSteer(); steer != nil {
			out = append(out, steer)
		}
	}
	return out, nil
}

// read turns a request into a signal. Whatever the engine could not read must
// be refused here: it cannot refuse a signal once that is stored.
func read(m *loopv1.SignalRequest) (out ledger.Signal, err error) {
	out = ledger.Signal{Turn: m.GetTurnId(), ID: m.GetSignalId()}
	if out.Turn == "" || out.ID == "" || len(out.Turn) > mostID || len(out.ID) > mostID {
		return out, errorf("turn_id or signal_id is missing or too long")
	}
	var objects, values []string
	about := true
	switch kind := m.GetKind().(type) {
	case *loopv1.SignalRequest_Stop:
		out.Kind, about = ledger.Stop, false
	case *loopv1.SignalRequest_SwitchModel:
		next := kind.SwitchModel
		out.Kind, about = ledger.Switch, false
		if next.GetRoute().GetProvider() == "" || next.GetRoute().GetModel() == "" {
			return out, errorf("the model route is incomplete")
		}
		objects = append(objects, next.GetMaterialsPatchJson(), next.GetRoute().GetCardJson(), next.GetRoute().GetOptionsJson())
		if text := next.GetDefinitionsJson(); text != "" {
			value, err := js.Parse(text)
			if _, ok := js.AsArray(value); err != nil || !ok {
				return out, errorf("definitions_json is not a list")
			}
		}
	case *loopv1.SignalRequest_Steer:
		out.Kind, out.Subject, out.Queued = ledger.Steer, kind.Steer.GetId(), int(kind.Steer.GetQueued())
		objects = append(objects, kind.Steer.GetMetadataJson())
	case *loopv1.SignalRequest_WithdrawSteer:
		out.Kind, out.Subject = ledger.Withdraw, kind.WithdrawSteer.GetId()
	case *loopv1.SignalRequest_FinishEarly:
		out.Kind, out.Subject = ledger.Early, kind.FinishEarly.GetEntryId()
	case *loopv1.SignalRequest_Decision:
		d := kind.Decision
		out.Kind, out.Subject = ledger.Decision, d.GetToolMessageId()
		if d.GetBatchSize() > 1 {
			out.Batch, out.Size = d.GetResolutionId(), int(d.GetBatchSize())
			if out.Batch == "" {
				return out, errorf("a batch needs a resolution_id")
			}
		}
		switch d.GetKind() {
		case "approve", "reject", "reject_continue", "skip":
		case "answer":
			if d.GetAnswer() == nil {
				return out, errorf("the answer is missing")
			}
		default:
			return out, errorf("unknown decision %q", d.GetKind())
		}
		objects = append(objects, d.GetAnswer().GetStateJson())
		values = append(values, d.GetAnswer().GetErrorJson())
		if d.GetApproval() != nil && d.GetApproval().BlacklistJson != nil {
			values = append(values, d.GetApproval().GetBlacklistJson())
		}
	case *loopv1.SignalRequest_ToolResult:
		result := kind.ToolResult
		out.Kind, out.Subject, out.Grant = ledger.Result, result.GetDispatchId(), result.GetGrant()
		objects = append(objects, result.GetMaterialsPatchJson(), result.GetMetadataJson())
		values = append(values, result.GetStateJson(), result.GetErrorJson())
	case *loopv1.SignalRequest_ToolInput:
		out.Kind, out.Subject = ledger.Input, kind.ToolInput.GetDispatchId()
		values = append(values, kind.ToolInput.GetAnswerJson())
	case *loopv1.SignalRequest_ClaimClientTool:
		out.Kind, out.Subject, out.Client = ledger.Claiming, kind.ClaimClientTool.GetDispatchId(), kind.ClaimClientTool.GetClientId()
		if out.Client == "" {
			return out, errorf("client_id is missing")
		}
	case *loopv1.SignalRequest_PlanUpdate:
		out.Kind, about = ledger.Update, false
		objects = append(objects, kind.PlanUpdate.GetMaterialsPatchJson())
		for _, tool := range kind.PlanUpdate.GetTools() {
			if tool.GetIdentifier() == "" {
				return out, errorf("a tool has no identifier")
			}
			objects = append(objects, tool.GetManifestJson())
		}
	case *loopv1.SignalRequest_ExternalEvents:
		out.Kind, about = ledger.External, false
		objects = append(objects, kind.ExternalEvents.GetEventsJson()...)
	default:
		return out, errorf("unknown kind of signal")
	}
	if about && out.Subject == "" {
		return out, errorf("the signal does not say what it is about")
	}
	for _, text := range objects {
		if text != "" {
			if err = isObject(text); err != nil {
				return out, err
			}
		}
	}
	for _, text := range values {
		if text != "" {
			if _, err = js.Parse(text); err != nil {
				return out, err
			}
		}
	}
	if out.Body, err = proto.Marshal(m); err != nil {
		return out, err
	}
	// The same decision may come again with a new ID and time.
	same := proto.CloneOf(m)
	same.SignalId, same.SentAtMs = "", 0
	out.Meaning, err = proto.MarshalOptions{Deterministic: true}.Marshal(same)
	return out, err
}
