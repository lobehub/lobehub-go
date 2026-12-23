package store

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/store/db"
)

// Allowed reports why the people of a turn may no longer use it, or is empty.
// The rules are those of LobeHub Server when a turn starts.
func (s *Store) Allowed(ctx context.Context, start *loopv1.StartRequest) (string, error) {
	scope := start.GetScope()
	q := db.New(s.pool)
	ask := db.ReadAccessParams{
		AgentID: scope.GetAgentId(), TopicID: scope.GetTopicId(), Child: scope.GetParentTurnId() != "",
		WorkspaceID: given(scope.GetWorkspaceId()), UserID: scope.GetUserId(), ThreadID: given(scope.GetThreadId()),
	}
	if visitor := scope.GetVisitor(); visitor != nil {
		ask.VisitorID, ask.ShareID = &visitor.UserId, &visitor.ShareId
	}
	access, err := q.ReadAccess(ctx, ask)
	switch {
	case err != nil:
		return "", err
	case !access.Conversation:
		return "The agent or the conversation is no longer available", nil
	case !access.Thread:
		return "The thread is no longer available", nil
	case !access.Share:
		return "The agent is no longer shared", nil
	case ask.WorkspaceID == nil:
		return "", nil
	}
	resources, err := q.ReadWorkspaceAccess(ctx, db.ReadWorkspaceAccessParams{
		WorkspaceID: ask.WorkspaceID, UserID: ask.UserID, AgentID: ask.AgentID, Child: ask.Child,
		TopicID: ask.TopicID, GroupID: given(scope.GetGroupId()),
	})
	if err != nil {
		return "", err
	}
	if !slices.ContainsFunc(resources, func(r db.ReadWorkspaceAccessRow) bool { return !usable(r) }) {
		return "", nil
	}
	return "The agent may no longer be used in this workspace", nil
}

// usable follows `canPerformResourceAction` for the action `use`.
func usable(r db.ReadWorkspaceAccessRow) bool {
	may := func(code string) bool { return slices.Contains(r.Codes, code) }
	curates := r.Role == "owner" || r.Role == "admin"
	invokes := curates || r.Role == "member" || may("ai_model:invoke:all") || may("ai_model:invoke:owner")
	switch {
	case !r.Visible || r.Role == "" || !invokes:
		return false
	case r.Creator || curates || may("agent:update:all"):
		return true
	case r.Level == "":
		// Agents and groups are open to all members unless somebody said otherwise.
		return true
	}
	return enough(r.Level) || enough(r.Granted)
}

func enough(level string) bool { return level == "use" || level == "edit" }

// Enrollment is whose device it is. A workspace is only set for a device that
// was added to it.
type Enrollment struct{ UserID, WorkspaceID string }

// Device finds the device a turn works on. It is false when the turn may not
// use it any more.
func (s *Store) Device(ctx context.Context, scope *loopv1.TurnScope, id string) (Enrollment, bool, error) {
	if visitor := scope.GetVisitor(); visitor != nil && !visitor.GetCanUseDevice() {
		return Enrollment{}, false, nil
	}
	row, err := db.New(s.pool).ReadDevice(ctx, db.ReadDeviceParams{
		DeviceID: id, UserID: scope.GetUserId(), WorkspaceID: given(scope.GetWorkspaceId()),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Enrollment{}, false, nil
	}
	if err != nil {
		return Enrollment{}, false, err
	}
	owner := Enrollment{UserID: row.UserID}
	if row.WorkspaceID != nil {
		owner.WorkspaceID = *row.WorkspaceID
	}
	return owner, true, nil
}

func given(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// Disabled reports whether the user turned off an API of a builtin tool, as
// `getConnectorToolPermission` does. Opening the settings of a builtin tool
// makes a connector for it. Whether an API needs approval is up to its
// manifest: LobeHub does not apply that setting to builtin tools.
func (s *Store) Disabled(ctx context.Context, scope *loopv1.TurnScope, identifier, api string) (bool, error) {
	rows, err := db.New(s.pool).ReadConnectors(ctx, db.ReadConnectorsParams{
		AgentID: scope.GetAgentId(), TopicID: scope.GetTopicId(), UserID: scope.GetUserId(), WorkspaceID: given(scope.GetWorkspaceId()),
		Identifier: identifier, ApiName: api,
	})
	if err != nil || len(rows) == 0 {
		return false, err
	}
	picked := rows[0]
	if !picked.Bound {
		// Connectors of the user carry a longer name, so this one is the shared
		// MCP server if there is any.
		if at := slices.IndexFunc(rows, func(r db.ReadConnectorsRow) bool { return !r.Own }); at >= 0 && rows[at].Callable {
			picked = rows[at]
		}
	}
	return picked.Permission == "disabled", nil
}
