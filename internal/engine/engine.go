// Package engine runs turns. A turn is one goroutine that asks the model,
// carries out the tools it wants and stores the result, step by step. The
// ledger holds its state between steps, so that another worker can go on, and
// the store writes the rows people see.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"time"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/js"
	"github.com/lobehub/lobehub-go/internal/ledger"
	"github.com/lobehub/lobehub-go/internal/provider"
	"github.com/lobehub/lobehub-go/internal/rules"
	"github.com/lobehub/lobehub-go/internal/store"
)

// Store writes the business records. *store.Store is the real one.
type Store interface {
	Claim(ctx context.Context, id string, epoch int64) (store.Turn, error)
	Heartbeat(ctx context.Context, t store.Turn) error
	OpenAnswer(ctx context.Context, t store.Turn, a store.NewAnswer) error
	SaveAnswer(ctx context.Context, t store.Turn, a store.Answer, p store.Progress, refused []store.NewTool) error
	DropAnswer(ctx context.Context, t store.Turn, id string) error
	OpenTools(ctx context.Context, t store.Turn, parent string, tools []store.NewTool) error
	FinishTool(ctx context.Context, t store.Turn, r store.ToolOutcome, p store.Progress, next *store.NewAnswer) error
	AddUserMessages(ctx context.Context, t store.Turn, messages []store.UserMessage) error
	Decide(ctx context.Context, t store.Turn, d store.Decision) error
	OpenGroup(ctx context.Context, t store.Turn, g store.Group) error
	FinishGroup(ctx context.Context, t store.Turn, id, summary string, sources []string) error
	DropGroup(ctx context.Context, t store.Turn, id string) error
	Park(ctx context.Context, t store.Turn, status string, at time.Time, totals store.Totals) error
	Finish(ctx context.Context, t store.Turn, end store.End) error
}

// Host is LobeHub Server: it runs tools and is told what became of a turn.
type Host interface {
	ExecuteTool(ctx context.Context, request *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error
	OnTurnEvent(ctx context.Context, event *loopv1.TurnEvent) error
}

// Request is one attempt to call a model.
type Request struct {
	Turn, LLMCall string
	Start         *loopv1.StartRequest
	Route         *loopv1.ModelRoute
	Payload       *js.Object
	// Activations places tools that joined during the run, or is nil.
	Activations *js.Object
	// Attempt counts from 1.
	Attempt, MaxAttempts int
	StartedAt            time.Time
	// Summary marks a request for a summary.
	Summary bool
}

// Models sends requests to models. The error of a call that failed upstream is
// a *provider.Failure. The completion then holds what arrived, and is nil when
// the request was refused.
type Models interface {
	Call(ctx context.Context, request *Request, emit func(provider.Event) error) (*provider.Completion, error)
}

// Tools runs the calls whose executor is not the host, for example on a device.
type Tools interface {
	ExecuteTool(ctx context.Context, request *loopv1.ExecuteToolRequest, receive func(*loopv1.ExecuteToolEvent) error) error
}

// Access reads what the people of a turn may use now.
type Access interface {
	// Allowed reports why the turn may not go on, or is empty.
	Allowed(ctx context.Context, start *loopv1.StartRequest) (string, error)
	// Revoked returns the sources of a context the turn may no longer read.
	Revoked(ctx context.Context, start *loopv1.StartRequest, ids []string) ([]string, error)
}

// Snapshots keeps what context each request added, by user and answer.
type Snapshots interface {
	Load(ctx context.Context, user string, ids []string) (map[string]*js.Object, error)
	// Commit stores a snapshot unless the answer has one, and returns the one
	// that counts.
	Commit(ctx context.Context, user, id string, snapshot *js.Object) (*js.Object, error)
}

// Viewer shows a running turn. It must not block.
type Viewer interface {
	Show(turn string, update Update)
	// Settle returns once those who watch know that a turn ended.
	Settle(ctx context.Context, ended *loopv1.TurnEvent) error
}

// Update is something people who watch a turn see. Its kinds are those of the
// previous engine's stream, and these:
//   - claimed: this worker has the turn. Data is a *Claimed.
//   - parked, resumed: Data has the status.
//   - tool_execute: a browser may claim a call.
//   - tool_input_required: a call needs an answer.
//   - ended: Data is the *loopv1.TurnEvent the host gets.
//   - left: nothing more comes from this worker.
type Update struct {
	Kind string
	// Answer is the message it belongs to, Call the model request.
	Answer, Call string
	Step         int
	Data         any
}

// Claimed describes a turn that begins here or goes on here.
type Claimed struct {
	Start *loopv1.StartRequest
	Epoch uint64
}

type Config struct {
	// Slots is how many turns run here at once.
	Slots     int
	Store     Store
	Host      Host
	Device    Tools
	Models    Models
	Access    Access
	Snapshots Snapshots
	Viewer    Viewer
	Names     rules.ToolNames
	Log       *slog.Logger
	Now       func() time.Time
	NewID     func() string
	// Mark returns 24 random hexadecimal digits.
	Mark func() string
}

// Engine runs the turns that the ledger hands out.
type Engine struct {
	Config
	*worker
	ledger *ledger.Ledger
}

func New(l *ledger.Ledger, c Config) *Engine {
	c.Now = orFunc(c.Now, time.Now)
	c.NewID = orFunc(c.NewID, rand.Text)
	c.Mark = orFunc(c.Mark, func() string {
		var mark [12]byte
		_, _ = rand.Read(mark[:])
		return hex.EncodeToString(mark[:])
	})
	if c.Log == nil {
		c.Log = slog.Default()
	}
	return &Engine{Config: c, worker: newWorker(), ledger: l}
}

func orFunc[T any](own, common func() T) func() T {
	if own == nil {
		return common
	}
	return own
}

func (e *Engine) leaving() bool {
	select {
	case <-e.draining:
		return true
	default:
		return false
	}
}
