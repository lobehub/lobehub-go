package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/loop"
)

// Only device receipts may arrive in different wire encodings. The host
// compares the status and the exact effect, ignoring transport measurements.
// The accepted raw receipt and its own SHA-256 are retained unchanged.
func receiptIdentity(a *v1.Action) (string, error) {
	r := a.Receipt
	content := r.ResultJson
	if a.Executor == "device" {
		var payload map[string]any
		if json.Unmarshal([]byte(content), &payload) != nil {
			return "", invalid("invalid device receipt")
		}
		if _, ok := payload["success"].(bool); !ok {
			return "", invalid("missing device disposition")
		}
		raw, err := json.Marshal([4]any{payload["success"], payload["content"], payload["error"], payload["state"]})
		if err != nil {
			return "", invalid("invalid device payload")
		}
		canonical, err := jsValue(raw, true)
		if err != nil {
			return "", invalid("invalid device payload")
		}
		content = string(canonical)
	}
	id := appendJSString([]byte{'['}, r.DispatchId)
	for _, v := range []string{r.ActionId, r.Status, content} {
		id = appendJSString(append(id, ','), v)
	}
	return fingerprint(append(id, ']')), nil
}

func validReceipt(p *v1.Proposal, r *v1.Receipt) bool {
	if p == nil || r == nil || !validID(r.ReceiptId) || !validID(p.DispatchId) || r.DispatchId != p.DispatchId || r.ActionId != p.ActionId || !bytes.Equal(r.ResultDigest, sum([]byte(r.ResultJson))) || !json.Valid([]byte(r.ResultJson)) {
		return false
	}
	switch r.Status {
	case "completed", "failed", "cancelled", "unknown":
		return true
	}
	return false
}

// The adapter and gateway can race to deliver the same dispatch. Redis
// deduplicates the evidence before *either* path is consumed by a model.
func (s *Service) acceptReceipt(ctx context.Context, turn string, generation, epoch uint64, c *v1.ClaimResponse, r *v1.Receipt) error {
	if !validReceipt(c.Action.Proposal, r) {
		return invalid("unbound tool result")
	}
	action := proto.CloneOf(c.Action)
	action.Receipt, action.Status, action.Version = r, r.Status, action.Version+1
	cmd := &v1.Command{Kind: "receipt", Action: action, CommandId: "receipt-" + fingerprint([]byte(r.DispatchId))}
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	page, err := s.Append(call, connect.NewRequest(&v1.AppendRequest{TurnId: turn, Generation: generation, Epoch: epoch, Command: cmd, Wake: true}))
	if err != nil {
		return err
	}
	if page.Msg.Sealed {
		return errSuperseded
	}
	return nil
}

// The inbox keeps the result as it was sent. Only the copy for the model and
// the checkpoint gets the shorter text of the host.
func replaceContent(r *v1.Receipt, content string) error {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal([]byte(r.ResultJson), &payload); err != nil || payload == nil {
		return invalid("unbound tool result")
	}
	text, err := json.Marshal(content)
	if err != nil {
		return err
	}
	payload["content"] = text
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	r.ResultJson, r.ResultDigest = string(raw), sum(raw)
	return nil
}

func (t *turn) persistReceipt(ctx context.Context, a *v1.Action) error {
	j, p := t.j, a.Proposal
	if !validReceipt(p, a.Receipt) {
		return invalid("unbound tool result")
	}
	res, err := t.actions.RecordReceipt(ctx, request(&v1.RecordReceiptRequest{TurnId: j.Turn, Epoch: j.Epoch, ActionId: p.ActionId, Receipt: a.Receipt, Grant: t.grants[p.ActionId]}, t.cfg.ServiceToken))
	if connect.CodeOf(err) == connect.CodeAlreadyExists {
		// Keep conflicting evidence for operator review. A different host
		// receipt can never authorize this body as the model input.
		evidence := &v1.Command{Kind: "receipt", CommandId: "receipt-" + fingerprint([]byte(p.DispatchId)), Action: a}
		raw, marshalErr := wire.Marshal(evidence)
		if marshalErr != nil {
			return marshalErr
		}
		if _, saveErr := t.store.execute(ctx, j.Turn, "quarantine", j.token, j.Epoch, p.DispatchId, raw); saveErr != nil {
			return saveErr
		}
		t.metrics.receiptConflicts.Add(1)
		a.Status, a.Receipt = "unknown", nil
		t.state.NextIntent = "action_rejected"
		return nil
	}
	if err != nil {
		return err
	}
	if res.Msg.OwnerTurn != "" && res.Msg.OwnerTurn != j.Turn || res.Msg.Version == 0 {
		return errors.New("ambiguous receipt owner or version")
	}
	a.Version = res.Msg.Version
	a.Status = a.Receipt.Status
	if res.Msg.Content != nil {
		if err = replaceContent(a.Receipt, *res.Msg.Content); err != nil {
			return err
		}
	}
	delete(t.grants, p.ActionId)
	return nil
}

// The text of the legacy runtime, for a host that gives no explanation.
const expiredContent = "No answer was received in time, so this request expired and the run was stopped."

// Only content and tool images enter model history. Empty successful content
// is valid. All other fields remain in the durable receipt for the host.
func actionOutput(a *v1.Action) (string, []*v1.Material) {
	if a.Receipt != nil {
		type image struct {
			URL       string `json:"url"`
			MediaType string `json:"mediaType"`
		}
		var payload struct {
			Content string `json:"content"`
			State   struct {
				Images []image `json:"images"`
			} `json:"state"`
		}
		if json.Unmarshal([]byte(a.Receipt.ResultJson), &payload) != nil {
			return payload.Content, nil
		}
		var parts []*v1.Material
		for _, img := range payload.State.Images {
			if img.URL == "" {
				continue
			}
			raw, _ := json.Marshal(img)
			parts = append(parts, &v1.Material{Kind: "tool-image", Text: string(raw)})
		}
		return payload.Content, parts
	}
	if loop.BackgroundChild(a) {
		raw, _ := json.Marshal(map[string]any{"state": "running", "actionId": a.Proposal.ActionId})
		return string(raw), nil
	}
	if a.Status == "pending" {
		// This exact string is also replayed by the host when rebuilding history.
		id, _ := json.Marshal(a.Proposal.ActionId)
		return `{"actionId":` + string(id) + `,"state":"pending_approval","executed":false,"instruction":"可继续独立工作，等待本动作的后续通知。"}`, nil
	}
	if a.DecisionContent != "" {
		return a.DecisionContent, nil
	}
	if a.Status == "expired" {
		return expiredContent, nil
	}
	if a.Status == "limited" {
		return "This tool reached its call limit. Use existing results or choose a different tool.", nil
	}
	return "", nil
}

func toolUsage(actions []*v1.Action) string {
	type stat struct {
		Name   string `json:"name"`
		Calls  int    `json:"calls"`
		Errors int    `json:"errors"`
		Time   int64  `json:"totalTimeMs"`
	}
	counts := map[string]*stat{}
	var byTool []*stat
	var calls int
	var duration int64
	for _, a := range actions {
		r := a.GetReceipt()
		if r == nil || r.Status == "rejected" || r.Status == "expired" {
			continue
		}
		name := a.GetProposal().GetCall().GetName()
		if name == "" {
			continue
		}
		c := counts[name]
		if c == nil {
			c = &stat{Name: name}
			counts[name] = c
			byTool = append(byTool, c)
		}
		var elapsed int64
		if r.StartedAtMs > 0 {
			elapsed = max(0, r.FinishedAtMs-r.StartedAtMs)
		}
		calls++
		duration += elapsed
		c.Calls++
		c.Time += elapsed
		if r.Status != "completed" {
			c.Errors++
		}
	}
	if calls == 0 {
		return ""
	}
	raw, _ := json.Marshal(map[string]any{"byTool": byTool, "totalCalls": calls, "totalTimeMs": duration})
	return string(raw)
}

// Every attempt has a compact outcome ledger, including refusals for which
// an explicit adapter proof allowed a new attempt. Completed output bytes
// remain in the iteration part and are not duplicated here.
func (t *turn) finishAttempt(run *v1.RunRecord) error {
	result := &v1.RunRecord{IterationNo: run.IterationNo, AttemptId: run.AttemptId, RequestKey: run.RequestKey, Digest: run.Digest, Provider: run.Provider, Model: run.Model, StartedAtMs: run.StartedAtMs, FinishedAtMs: run.FinishedAtMs, Usage: run.Usage, ErrorClass: run.ErrorClass, FinishReason: run.FinishReason, MetadataJson: run.MetadataJson, SearchJson: run.SearchJson, FileIds: run.FileIds, ContextAccountingJson: run.ContextAccountingJson}
	raw, err := wire.Marshal(result)
	if err == nil {
		t.j.attemptResult = raw
	}
	return err
}
