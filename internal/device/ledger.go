package device

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Only a fixed journal owner can admit a new dispatch. Discovery state,
// gateways serving sockets and terminal streams can all disappear without
// erasing the evidence that an effect may already have started.
func (h *Hub) journal(msg peerRequest) (peerReply, error) {
	if c := h.replicas; c != nil {
		if owner := c.journal(msg.Packet.Request.Target); owner != c.cfg.InstanceID {
			return c.request(h.ctx, owner, msg)
		}
	}
	return h.ledger(msg)
}

func (h *Hub) ledger(msg peerRequest) (peerReply, error) {
	var out peerReply
	req := msg.Packet.Request
	switch msg.Method {
	case "pty":
		return out, h.reservePTY(req)
	case "epoch":
		// A reconnect wave shares group commits. No epoch leaves this
		// method until the corresponding transaction is durable.
		err := h.db.Batch(func(tx *bolt.Tx) error {
			if err := h.checkRoute(tx, req, true); err != nil {
				return err
			}
			n, err := tx.Bucket(sessions).NextSequence()
			out.Epoch = n
			return err
		})
		return out, err
	case "reserve":
		if msg.Record == nil || len(msg.Record.Digest) != 64 || !req.valid() || req.Arguments != nil || req.DeadlineMS <= time.Now().UnixMilli() {
			return out, errConflict
		}
		if req.Identifier == DelegatedNamespace && (req.ToolName != DelegatedTool || req.ToolCallID != DelegatedCallID(req.OperationID) || len(msg.Record.SessionDigest) != 64) {
			return out, errConflict
		}
		rec, fresh, err := h.reserveLocal(req, msg.Record.Digest, msg.Record.SessionDigest)
		out.Record = &rec
		out.Fresh = fresh
		return out, err
	case "find":
		rec, err := h.findLocal(req.Target, req.DispatchID, req.OperationID, req.ToolCallID)
		out.Record = &rec
		return out, err
	case "cas":
		change := msg.Record
		if change == nil || change.Target != req.Target || change.DispatchID != req.DispatchID {
			return out, errConflict
		}
		err := h.updateLocal(req.Target, req.DispatchID, func(cur *record) error {
			if cur.Revision != change.Revision || cur.Digest != change.Digest ||
				(cur.Receipt != "" && cur.Receipt != change.Receipt) ||
				(cur.Outcome.Status == "completed" && (change.Outcome.Status != "completed" || !bytes.Equal(cur.Outcome.Result, change.Outcome.Result))) {
				return errConflict
			}
			if change.Outcome.Status != "unknown" && !cur.validDelegation(change.Outcome.Result, change.Outcome.Status == "pending") {
				return errConflict
			}
			cur.Outcome = change.Outcome
			cur.Receipt = change.Receipt
			cur.Detached = cur.Detached || change.Detached
			cur.Direct = cur.Direct || change.Direct
			return nil
		})
		return out, err
	case "pending":
		err := h.db.View(func(tx *bolt.Tx) error {
			cursor := tx.Bucket(unsettled).Cursor()
			prefix := indexKey(req.Target, "")
			for k, v := cursor.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix) && len(out.Pending) < 128; k, v = cursor.Next() {
				rec, err := load(tx, v)
				if err != nil {
					return err
				}
				if rec.Target == req.Target && rec.SessionEpoch != req.SessionEpoch {
					// A reconnect can query an earlier effect. Never forward a payload
					// or issue an offer for one of these uncertain actions.
					out.Pending = append(out.Pending, Request{Target: rec.Target, DispatchID: rec.DispatchID, OperationID: rec.OperationID, ActionID: rec.ActionID, ToolCallID: rec.ToolCallID, DeadlineMS: rec.DeadlineMS})
				}
			}
			return nil
		})
		return out, err
	}
	return out, errConflict
}

func (h *Hub) reserve(req Request) (record, bool, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return record{}, false, err
	}
	binding := &record{Digest: digest(raw)}
	if req.Identifier == DelegatedNamespace {
		session := DelegatedSession(req.Arguments)
		if session == "" {
			return record{}, false, errConflict
		}
		binding.SessionDigest = digest([]byte(session))
	}
	req.Arguments = nil
	out, err := h.journal(peerRequest{Method: "reserve", Packet: packet{Request: req}, Record: binding})
	if err != nil {
		return record{}, false, err
	}
	if out.Record == nil || out.Record.Target != req.Target || out.Record.DispatchID != req.DispatchID {
		return record{}, false, errConflict
	}
	return *out.Record, out.Fresh, nil
}

func (h *Hub) find(t Target, id, op, tool string) (record, error) {
	req := Request{Target: t, DispatchID: id, OperationID: op, ToolCallID: tool}
	out, err := h.journal(peerRequest{Method: "find", Packet: packet{Request: req}})
	if err != nil {
		return record{}, err
	}
	if out.Record == nil || out.Record.Target != t || id != "" && out.Record.DispatchID != id {
		return record{}, errConflict
	}
	return *out.Record, nil
}

func (h *Hub) update(t Target, id string, change func(*record) error) error {
	if c := h.replicas; c == nil || c.journal(t) == c.cfg.InstanceID {
		return h.updateLocal(t, id, change)
	}
	for range 4 {
		rec, err := h.find(t, id, "", "")
		if err != nil {
			return err
		}
		if err = change(&rec); err != nil {
			return err
		}
		_, err = h.journal(peerRequest{Method: "cas", Packet: packet{Request: Request{Target: t, DispatchID: id}}, Record: &rec})
		if !errors.Is(err, errConflict) {
			return err
		}
	}
	return errRouting
}
