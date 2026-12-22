package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

// The host reloads granted actions and their private results. The cache only
// binds the versions already observed by this worker. An older approval may
// never replace a later rejection, expiration or receipt from the host.
type observedAction struct {
	ID, Dispatch, Status string
	Version              uint64
	Arguments, Result    []byte
}

func observed(a *v1.Action) observedAction {
	p := a.GetProposal()
	return observedAction{
		ID: p.GetActionId(), Dispatch: p.GetDispatchId(), Version: a.GetVersion(), Status: a.GetStatus(),
		Arguments: p.GetArgsDigest(), Result: a.GetReceipt().GetResultDigest(),
	}
}

type actionParts [][]byte

func (p actionParts) root() ([]byte, error) {
	if len(p) == 0 {
		return nil, nil
	}
	h := sha256.New()
	for _, digest := range p {
		if len(digest) != sha256.Size {
			return nil, errCorrupt
		}
		h.Write(digest)
	}
	return h.Sum(nil), nil
}

func (p actionParts) set(key, body []byte) error {
	if len(key) != 9 || key[0] != 'a' {
		return errCorrupt
	}
	n := binary.BigEndian.Uint64(key[1:])
	if n >= uint64(len(p)) {
		return errCorrupt
	}
	p[n] = sum(body)
	return nil
}

func (p actionParts) project(item part) ([]byte, error) {
	if !validPart(item.key, item.value) {
		return nil, errCorrupt
	}
	action := new(v1.Action)
	if proto.Unmarshal(item.value[sha256.Size:], action) != nil || action.GetProposal().GetActionId() == "" || action.Version == 0 {
		return nil, errCorrupt
	}
	body, err := json.Marshal(observed(action))
	if err != nil {
		return nil, err
	}
	return body, p.set(item.key, body)
}

func (t *turn) checkActions(h *checkpointHead, blob map[string]string) error {
	current := t.input.GetRecovery().GetActions()
	if h.Actions < 0 || h.Actions > len(current) {
		return errCorrupt
	}
	if h.Actions == 0 && len(h.ActionsRoot) == 0 {
		return nil
	}
	actions := make(map[string]*v1.Action, len(current))
	for _, a := range current {
		actions[a.GetProposal().GetActionId()] = a
	}
	parts := make(actionParts, h.Actions)
	for n := range h.Actions {
		key := partID('a', n)
		raw := []byte(blob[string(key)])
		var o observedAction
		if parts.set(key, raw) != nil || json.Unmarshal(raw, &o) != nil || o.ID == "" || o.Version == 0 {
			return errCorrupt
		}
		a := actions[o.ID]
		if a == nil || a.Version < o.Version || a.GetProposal().GetDispatchId() != o.Dispatch {
			return errCorrupt
		}
		// A newer decision is applied from PG. A same-version body must agree.
		if a.Version == o.Version {
			check, _ := json.Marshal(observed(a))
			if !bytes.Equal(raw, check) {
				return errCorrupt
			}
		}
		delete(actions, o.ID)
	}
	root, err := parts.root()
	if err != nil || !bytes.Equal(h.ActionsRoot, root) {
		return errCorrupt
	}
	return nil
}
