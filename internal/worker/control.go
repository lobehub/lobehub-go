package worker

import (
	"connectrpc.com/connect"
	"context"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
	"time"
)

// This is an optional prefix. A missing projection (including an action
// receipt), gap, corrupt row or stale head forces the ordinary PG read.
// No command is applied until the host validates the ref under its lock.
func (t *turn) cachedCommands(ctx context.Context, req *v1.SyncRequest) []*v1.Command {
	j := t.j
	if t.control == nil || j.WorkspaceKey == "" || j.Seen == 0 {
		return nil
	}
	call, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	page, err := t.control.Inspect(call, connect.NewRequest(&v1.ControlLookup{
		Key:      &v1.ControlKey{DeploymentId: t.cfg.DeploymentID, TurnId: j.Turn, Partition: j.WorkspaceKey},
		AfterSeq: j.Seen, Limit: 32,
	}))
	if err != nil {
		return nil
	}
	h := page.Msg.Head
	if h == nil || h.Generation != j.Generation || h.Epoch != j.Epoch || len(page.Msg.Commands) == 0 ||
		h.AcceptedSeq != j.Seen+uint64(len(page.Msg.Commands)) {
		return nil
	}
	commands := make([]*v1.Command, len(page.Msg.Commands))
	for n, wire := range page.Msg.Commands {
		cmd := new(v1.Command)
		if proto.Unmarshal(wire, cmd) != nil || cmd.Seq != j.Seen+uint64(n)+1 || cmd.Action != nil {
			return nil
		}
		commands[n] = cmd
	}
	req.CachedControlRef = h.Ref
	req.CachedThrough = h.AcceptedSeq
	return commands
}
