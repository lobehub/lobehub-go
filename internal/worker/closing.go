package worker

import (
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

// closingPrompt is the legacy wording. The host admits a request past the
// limits only when it carries no tools and ends with a system message.
const closingPrompt = "You have reached the step or time limit for this run. Write your final response now: summarize what you completed, list what remains unfinished, and recommend the next steps. Do not attempt to use any tools."

func (t *turn) limit() string {
	return loop.Limit(t.input.Plan.Budget, t.state, time.Now().UnixMilli())
}

func (t *turn) overtime() bool {
	end := t.input.Plan.Budget.DeadlineMs
	return end > 0 && time.Now().UnixMilli() >= end
}

// ask appends the closing prompt to a copy, because history keeps the messages.
func ask(messages []*v1.ModelMessage) []*v1.ModelMessage {
	return append(append(make([]*v1.ModelMessage, 0, len(messages)+1), messages...), &v1.ModelMessage{Role: "system", Content: closingPrompt})
}

// conclude makes the closing answer the last request of this turn. Calls it
// still asks for are not run. Without any text the limit itself is the outcome.
func (t *turn) conclude(run *v1.RunRecord, limit string) {
	d := t.state
	if d.NextIntent == "stopped" {
		return
	}
	if refusedEmpty(run) {
		// A host of an earlier release admits no request past the limits.
		t.j.Closed, d.NextIntent = true, limit
		return
	}
	if run.ErrorClass != "" {
		return
	}
	t.j.Closed = true
	if len(run.Response.ToolCalls) > 0 {
		if run.Response.Content == "" {
			d.NextIntent = limit
			return
		}
		run.Response.ToolCalls, run.FinishReason = nil, "stop"
	}
	d.NextIntent = "finish"
	if t.actionChange {
		// A tool approved meanwhile still runs, and its card shows the result.
		d.NextIntent = "actions"
	}
}

// refusedEmpty reports a request that the host did not admit.
func refusedEmpty(run *v1.RunRecord) bool {
	return run.ErrorClass == "adapter_refused" && run.Response.GetContent() == "" && run.Response.GetReasoning() == "" && len(run.Response.GetToolCalls()) == 0
}
