package worker

import (
	"fmt"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// These are two transport representations of the same device result. The
// Go gateway and the host disagree on neither nested key order nor timing.
func TestDeviceReceiptCanonicalEffectAndConflict(t *testing.T) {
	tr := localJournal(t)
	other := testScheduler(t, tr.cfg)
	ctx := t.Context()
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", OriginTurn: tr.j.Turn, OwnerTurn: tr.j.Turn, Call: &v1.ToolCall{Id: "one", Name: "read"}}
	command := func(id, body string) *v1.Command {
		r := &v1.Receipt{ActionId: p.ActionId, DispatchId: p.DispatchId, ReceiptId: id, Status: "completed", ResultJson: body, ResultDigest: sum([]byte(body))}
		return &v1.Command{CommandId: id, Kind: "receipt", Action: &v1.Action{Executor: "device", Status: "completed", Proposal: p, Receipt: r, Version: 2}}
	}
	first := command("inline", `{"content":"A<&>中","success":true,"state":{"z":[{"b":2,"a":-0}],"\ue000":3,"😀":4,"11":"late","2":"before"},"executionTimeMs":21}`)
	// SHA256(JSON.stringify([dispatchId, actionId, status, canonicalDevice(value)]))
	if digest, err := receiptIdentity(first.Action); err != nil || digest != "7d0d043aa609ef54490c37b6ffbdfb537c4b3cf79a8cc43cc9c7e1b891b96406" {
		t.Fatal("incompatible host receipt identity", digest, err)
	}
	if reply := appendInbox(t, tr.Service, first); reply.AcceptedSeq != 2 || reply.Duplicate {
		t.Fatal("original effect not accepted")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			duplicate := command(fmt.Sprintf("same-%d", i), `{"executionTimeMs":456,"success":true,"error":null,"content":"A\u003c&>中","state":{"😀":4,"\ue000":3,"2":"before","11":"late","z":[{"a":0.0,"b":2.0}]}}`)
			duplicate.Action.Receipt.FinishedAtMs = 1000 + int64(i)
			svc := []*Service{tr.Service, other}[i%2]
			response, err := svc.Append(ctx, connect.NewRequest(&v1.AppendRequest{TurnId: tr.j.Turn, Generation: 1, Command: duplicate}))
			if err != nil || !response.Msg.Duplicate || response.Msg.AcceptedSeq != 2 {
				t.Errorf("redelivery changed the accepted result: %v", err)
			}
		})
	}
	wg.Wait()
	k := tr.store.keys(tr.j.Turn)[0]
	if tr.store.db.HExists(ctx, k, "conflict:d").Val() {
		t.Fatal("equal device result quarantined")
	}
	conflict := command("disputed", `{"success":true,"content":"different"}`)
	for _, cmd := range []*v1.Command{conflict, command("another", `{"success":true,"content":"also different"}`)} {
		if _, err := other.Append(ctx, connect.NewRequest(&v1.AppendRequest{TurnId: tr.j.Turn, Command: cmd})); connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatal("lost conflict", err)
		}
	}
	body, err := tr.store.db.HGet(ctx, k, "conflict:d").Bytes()
	var retained v1.Command
	if err != nil || proto.Unmarshal(body, &retained) != nil || !proto.Equal(&retained, conflict) {
		t.Fatal("did not retain the first disputed result", err)
	}
	current, err := tr.store.inspect(ctx, &v1.InspectRequest{TurnId: tr.j.Turn, AfterSeq: 1, Limit: 4})
	if err != nil || current.AcceptedSeq != 2 || len(current.Commands) != 1 || !proto.Equal(current.Commands[0].GetAction(), first.Action) || other.metrics.receiptConflicts.Load() != 2 {
		t.Fatal("conflicting evidence replaced the first result or advanced the cursor", err)
	}
}

func TestNonDeviceReceiptRequiresOriginalBytes(t *testing.T) {
	a := &v1.Action{Executor: "adapter", Receipt: &v1.Receipt{DispatchId: "d", ActionId: "a", Status: "completed", ResultJson: `{"success":true,"executionTimeMs":4}`}}
	before, err := receiptIdentity(a)
	if err != nil {
		t.Fatal(err)
	}
	a.Receipt.ResultJson = `{"success":true,"executionTimeMs":5}`
	if after, err := receiptIdentity(a); err != nil || after == before {
		t.Fatal("adapter receipt compared as a device")
	}
}
