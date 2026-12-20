package worker

import (
	"context"
	"slices"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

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
	effective := proto.CloneOf(q.Plan)
	plan.FilterBuiltinTools(effective)
	_, blocked := plan.FilterMaterialRoute(effective)
	messages, missing, err := plan.PreviewHistory(effective.Route, q.Messages)
	if err != nil {
		return nil, invalid("invalid preview history")
	}
	estimate := plan.Estimate(effective, plan.System(effective), messages)
	estimate.OperationId, estimate.HistoryRev, estimate.PendingActions = q.OperationId, q.HistoryRev, q.PendingActions
	estimate.Unknown = append(estimate.Unknown, q.Unknown...)
	if (blocked || missing) && !slices.Contains(estimate.Unknown, "required_material") {
		estimate.Unknown = append(estimate.Unknown, "required_material")
	}
	return connect.NewResponse(estimate), nil
}
