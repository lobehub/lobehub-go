package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/lobehub/lobehub-go/internal/store/db"
)

// Review is one call that waits for a person. One card per call keeps the
// permission for one tool from covering the others of the same answer.
type Review struct {
	ActionID     string
	MessageID    string
	CallID       string
	APIName      string
	ApprovalMode string
	// Digest covers what the person approves: tool, version and arguments.
	Digest    string
	StepIndex int
	Deadline  time.Time
}

func hashJSON(parts ...any) string {
	raw, err := json.Marshal(parts)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// stableUUID follows taskId of LobeHub, which locates the same records.
func stableUUID(parts ...any) string {
	h := hashJSON(append([]any{"agent-turn", 1}, parts...)...)
	return "a17" + h[3:8] + "-" + h[8:12] + "-8" + h[13:16] + "-8" + h[17:20] + "-" + h[20:32]
}

func reviewID(turn, action string) string { return stableUUID("review", turn, action) }

// OpenReviews records the requests and returns the ones that are new, by
// message, so that a retry notifies nobody twice.
func (s *Store) OpenReviews(ctx context.Context, t Turn, parent string, tools []NewTool, reviews []Review) (created []string, err error) {
	cards, err := toolRows(tools)
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(reviews))
	for _, r := range reviews {
		token := make([]byte, 32)
		if _, err := rand.Read(token); err != nil {
			return nil, err
		}
		mode := r.ApprovalMode
		if mode == "" {
			mode = "manual"
		}
		rows = append(rows, map[string]any{
			"id": reviewID(t.ID, r.ActionID), "tool_call_id": r.CallID, "approval_mode": mode, "message_id": r.MessageID,
			"step_index": max(0, r.StepIndex), "revision": hashJSON(r.ActionID, r.Digest), "token": hex.EncodeToString(token),
			"api_name": clampName(clean(r.APIName)), "deadline": isoTime(r.Deadline),
		})
	}
	encoded, err := json.Marshal(rows)
	if err != nil {
		return nil, err
	}
	err = s.write(ctx, t, rowsOnly, func(q *db.Queries) error {
		if err := openTools(ctx, q, t, parent, cards); err != nil {
			return err
		}
		created, err = q.OpenReviews(ctx, db.OpenReviewsParams{OperationID: t.ID, UserID: t.UserID, WorkspaceID: t.WorkspaceID, Rows: encoded})
		return err
	})
	return created, err
}

// Decision is what a person answered.
type Decision struct {
	ActionID string
	SignalID string
	ActorID  string
	// Action is stored for the audit, for example {"type":"approve"}.
	Action json.RawMessage
	// Card is the change to the tool message. An approval changes only its
	// intervention; an answer or a refusal is also its result.
	Card      *ToolOutcome
	MessageID string
	// Approved leaves the content alone, because the tool still has to run.
	Approved     bool
	Intervention json.RawMessage
	// Arguments replace those of the model when the person edited them.
	Arguments *string
	CallID    string
	AnswerID  string
}

// Decide records a decision together with the card it changes.
func (s *Store) Decide(ctx context.Context, t Turn, d Decision) error {
	var e encoder
	plugin := db.SaveToolPluginParams{ID: d.MessageID, Intervention: e.json(d.Intervention)}
	if d.Arguments != nil {
		arguments := clean(*d.Arguments)
		plugin.Arguments = &arguments
	}
	action := e.object(d.Action)
	if e.err != nil {
		return e.err
	}
	review := reviewID(t.ID, d.ActionID)
	resolution := stableUUID("decision", review, d.SignalID)
	return s.write(ctx, t, rowsOnly, func(q *db.Queries) error {
		n, err := q.OpenResolution(ctx, db.OpenResolutionParams{
			ID: resolution, ReviewID: review, OperationID: t.ID, ActorID: d.ActorID, Action: action,
		})
		if err != nil {
			return err
		}
		if n > 0 {
			if err := q.ResolveReview(ctx, db.ResolveReviewParams{ID: review, OperationID: t.ID, ResolutionID: &resolution}); err != nil {
				return err
			}
		}
		if err := q.SaveToolPlugin(ctx, plugin); err != nil {
			return err
		}
		if d.Arguments != nil && d.AnswerID != "" {
			if err := q.CorrectCall(ctx, db.CorrectCallParams{ID: d.AnswerID, CallID: d.CallID, Arguments: *plugin.Arguments}); err != nil {
				return err
			}
		}
		if d.Card != nil {
			return closeTool(ctx, q, t, *d.Card)
		}
		return nil
	})
}
