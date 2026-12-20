package worker

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

type revokedHost struct {
	rpc.TurnServiceClient
	lease int64
}

func (h revokedHost) Sync(_ context.Context, _ *connect.Request[v1.SyncRequest]) (*connect.Response[v1.SyncResponse], error) {
	return connect.NewResponse(&v1.SyncResponse{Revoked: true, LeaseUntilMs: h.lease}), nil
}

func TestSharedAccessRevokedDuringImport(t *testing.T) {
	old, next := sharedFixture(t)
	addLocalRun(old, 256)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	importTurn(t, next)
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	next.host = revokedHost{}
	if code := connect.CodeOf(next.sync(context.Background())); code != connect.CodePermissionDenied {
		t.Fatal("did not discard revoked claim", code)
	}
	if next.state.NextIntent != "stopped" || len(next.shared.drafts) != 2 {
		t.Fatal("retained transferred checkpoints")
	}
	if code := connect.CodeOf(next.checkpoint(dispatched)); code != connect.CodePermissionDenied {
		t.Fatal("revoked owner advanced", code)
	}
	for range 2 {
		if err := next.shared.saveDraft(context.Background(), <-next.shared.drafts); err != nil {
			t.Fatal(err)
		}
	}
	for epoch := uint64(1); epoch <= 2; epoch++ {
		if next.shared.db.Exists(context.Background(), next.shared.keys(next.j, epoch)[1]).Val() != 0 {
			t.Fatal("still holding private state", epoch)
		}
	}
}

func TestRevokedCompatibility(t *testing.T) {
	tr := localJournal(t)
	tr.host = revokedHost{lease: 100}
	if err := tr.sync(context.Background()); err != nil || tr.state.NextIntent != "stopped" {
		t.Fatal("older host still expects a stopped commit", err)
	}
}
