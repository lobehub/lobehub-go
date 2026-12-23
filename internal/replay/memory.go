package replay

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lobehub/lobehub-go/internal/store"
)

// memory stands in for the database. The engine never reads its rows back, so
// it only keeps what a call was answered with and how the turn ended. One
// goroutine writes at a time.
type memory struct {
	turn  string
	texts map[string]string
	last  *End
}

func (m *memory) end() *End { return m.last }

func (m *memory) Claim(_ context.Context, id string, epoch int64) (store.Turn, error) {
	m.last = nil
	return store.Turn{ID: id, Epoch: epoch}, nil
}

func (m *memory) opened(rows []store.NewTool) {
	for _, row := range rows {
		m.texts[row.ID] = row.Content
	}
}

func (m *memory) SaveAnswer(_ context.Context, _ store.Turn, _ store.Answer, _ *store.Progress, refused []store.NewTool) error {
	m.opened(refused)
	return nil
}

func (m *memory) OpenTools(_ context.Context, _ store.Turn, _ string, tools []store.NewTool) error {
	m.opened(tools)
	return nil
}

func (m *memory) FinishTool(_ context.Context, _ store.Turn, r store.ToolOutcome, _ store.Progress, _ *store.NewAnswer) error {
	m.texts[r.ID] = r.Content
	return nil
}

func (m *memory) Decide(_ context.Context, _ store.Turn, d store.Decision) error {
	if d.Card != nil {
		m.texts[d.MessageID] = d.Card.Content
	}
	return nil
}

func (m *memory) Park(_ context.Context, _ store.Turn, status string, _ time.Time, _ store.Totals) error {
	m.last = &End{Status: status}
	return nil
}

func (m *memory) Finish(_ context.Context, _ store.Turn, end store.End) error {
	m.opened(end.Refused)
	for _, closed := range end.Closed {
		m.texts[closed.ID] = closed.Content
	}
	m.last = &End{Status: end.Status, Reason: end.CompletionReason, Finish: end.FinishReason, Error: json.RawMessage(end.Error)}
	return nil
}

func (m *memory) Heartbeat(context.Context, store.Turn) error                            { return nil }
func (m *memory) OpenAnswer(context.Context, store.Turn, store.NewAnswer) error          { return nil }
func (m *memory) DropAnswer(context.Context, store.Turn, string) error                   { return nil }
func (m *memory) AddUserMessages(context.Context, store.Turn, []store.UserMessage) error { return nil }
func (m *memory) OpenGroup(context.Context, store.Turn, store.Group) error               { return nil }
func (m *memory) DropGroup(context.Context, store.Turn, string) error                    { return nil }
func (m *memory) FinishGroup(context.Context, store.Turn, string, string, []string) error {
	return nil
}
func (m *memory) Remains(context.Context, string) (*store.Remains, error) { return nil, nil }
