package worker

import (
	"context"
	"slices"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/plan"
)

// Preview is isolated from the event loop. In particular it never acquires
// ownership, advances the inbox cursor or materializes attachments.
func (s *Service) Preview(ctx context.Context, r *connect.Request[v1.PreviewRequest]) (*connect.Response[v1.ContextEstimate], error) {
	q := r.Msg
	if q.OperationId == "" || q.Plan.GetGeneration() == 0 || q.Plan.GetRoute().GetModel() == "" || q.Plan.Route.Provider == "" || len(q.Unknown) > 64 || slices.Contains(q.Plan.Features, "visitor.v1") {
		return nil, invalid("invalid preview scope")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := new(plan.Compiler).Compile(plan.Input{Plan: q.Plan, History: q.Messages, Preview: true})
	if err != nil {
		return nil, invalid("invalid preview history")
	}
	estimate := out.Estimate
	estimate.OperationId, estimate.HistoryRev, estimate.PendingActions = q.OperationId, q.HistoryRev, q.PendingActions
	estimate.Unknown = append(estimate.Unknown, q.Unknown...)
	return connect.NewResponse(estimate), nil
}
