package device

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// A synchronous reply can request a completion watch. That intermediate
// observation must never overwrite a faster final callback.
func validateResult(raw json.RawMessage) (bool, bool) {
	var body struct {
		Success *bool           `json:"success"`
		Content *string         `json:"content"`
		State   json.RawMessage `json:"state"`
	}
	if len(raw) > maxWire-8192 || json.Unmarshal(raw, &body) != nil || body.Success == nil || body.Content == nil {
		return false, false
	}
	var state struct {
		CompletionWatch bool `json:"completionWatch"`
	}
	_ = json.Unmarshal(body.State, &state)
	return state.CompletionWatch, true
}

func (h *Hub) receive(s *session, m envelope) {
	watch, ok := validateResult(m.Result)
	if !ok || !validID(m.RequestID) {
		return
	}
	var result Result
	err := h.update(s.Target, m.RequestID, func(r *record) error {
		if r.Target != s.Target || r.SessionEpoch != s.SessionEpoch || !r.validDelegation(m.Result, watch) {
			return errConflict
		}
		if r.Outcome.Status == "unknown" {
			r.Outcome = Result{Status: "completed", Result: m.Result}
			r.Direct = !watch
			if watch {
				r.Outcome.Status = "pending"
			}
		}
		result = r.Outcome
		return nil
	})
	if err != nil {
		return
	}
	h.resolve(pendingDispatch{s.Target, s.SessionEpoch, m.RequestID}, result)
}

func (h *Hub) resolve(key pendingDispatch, result Result) {
	h.mu.Lock()
	if ch := h.pending[key]; ch != nil {
		select {
		case ch <- result:
		default:
		}
	}
	h.mu.Unlock()
}

// A reconnect is allowed to deliver the original device's receipt even when
// its current session no longer owns execution. The original registration,
// never fields chosen by the device, determines the host dispatch identity.
func (h *Hub) complete(s *session, m envelope) string {
	watch, ok := validateResult(m.Result)
	if !ok || watch || !validID(m.OperationID) || !validID(m.ToolCallID) {
		return "rejected"
	}
	// Compare the same escaped, compact wire form retained by the journal.
	normalized, err := json.Marshal(m.Result)
	if err != nil {
		return "rejected"
	}
	m.Result = normalized
	r, err := h.find(s.Target, m.RequestID, m.OperationID, m.ToolCallID)
	if errors.Is(err, errMissing) {
		return "rejected"
	}
	if err != nil {
		return "retry"
	}
	if r.Receipt == "rejected" || !r.validDelegation(m.Result, false) {
		return "rejected"
	}
	if r.Outcome.Status == "completed" {
		if !bytes.Equal(m.Result, r.Outcome.Result) {
			return "rejected"
		}
		if r.Receipt == "delivered" {
			return "delivered"
		}
	}
	// Keep the original evidence before external I/O. A retry of the
	// callback after an uncertain response uses the exact same dispatch ID.
	err = h.update(s.Target, r.DispatchID, func(rec *record) error {
		if rec.Outcome.Status == "completed" && !bytes.Equal(rec.Outcome.Result, m.Result) {
			return errConflict
		}
		rec.Outcome = Result{Status: "completed", Result: m.Result}
		return nil
	})
	if errors.Is(err, errConflict) {
		return "rejected"
	}
	if err != nil {
		return "retry"
	}
	// The completion may precede (or replace) the synchronous reply.
	// Release any waiting call once the journal owns the evidence. The host
	// independently deduplicates the callback against a direct response.
	h.resolve(pendingDispatch{r.Target, r.SessionEpoch, r.DispatchID}, Result{Status: "completed", Result: m.Result})
	return h.deliver(r, m.Result)
}

func (h *Hub) deliver(r record, body json.RawMessage) string {
	payload, err := json.Marshal(struct {
		Target
		Engine      string          `json:"engine"`
		OperationID string          `json:"operationId"`
		ToolCallID  string          `json:"toolCallId"`
		ActionID    string          `json:"actionId"`
		DispatchID  string          `json:"dispatchId"`
		Result      json.RawMessage `json:"result"`
	}{r.Target, "go-v1", r.OperationID, r.ToolCallID, r.ActionID, r.DispatchID, body})
	if err != nil {
		return "rejected"
	}
	endpoint := strings.TrimRight(h.cfg.HostURL, "/") + "/api/agent/device-tool-completion"
	req, err := http.NewRequestWithContext(h.ctx, "POST", endpoint, bytes.NewReader(payload))
	if err != nil {
		return "retry"
	}
	req.Header.Set("Authorization", "Bearer "+h.cfg.ReceiptToken)
	req.Header.Set("Content-Type", "application/json")
	res, err := h.http.Do(req)
	if err != nil {
		return "retry"
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	res.Body.Close()
	state := "delivered"
	switch res.StatusCode {
	case 400, 403, 404, 409, 410, 422:
		state = "rejected"
	default:
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return "retry"
		}
	}
	first := false
	if h.update(r.Target, r.DispatchID, func(rec *record) error {
		if rec.Digest != r.Digest || rec.SessionEpoch != r.SessionEpoch {
			return errConflict
		}
		first = rec.Receipt == ""
		if first {
			rec.Receipt = state
		} else {
			state = rec.Receipt
		}
		return nil
	}) != nil {
		return "retry"
	}
	if first && state == "delivered" {
		h.receipts.Add(1)
	}
	return state
}
