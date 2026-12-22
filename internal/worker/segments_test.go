package worker

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

func localJournal(t testing.TB) *turn { t.Helper(); return journalAt(t, 1) }

func journalAt(t testing.TB, generation uint64) *turn {
	t.Helper()
	path := filepath.Join(t.TempDir(), "queue")
	db, err := openJournal(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{store: db}
	t.Cleanup(func() { s.store.db.Close() })
	job := wake()
	job.Generation = generation
	if err = db.enqueue(job); err != nil {
		t.Fatal(err)
	}
	j, err := db.next(nil)
	if err != nil || j == nil {
		t.Fatal(err)
	}
	j.Operation, j.User, j.Extended, j.Epoch, j.Revision = j.Turn, "user", true, 1, 1
	input := &v1.AcquireResponse{TurnId: j.Turn, OperationId: j.Turn, HistoryRev: 1, Epoch: 1, UserId: "user", UserMessageId: "u", AssistantMessageId: "a", AcceptedSeq: 1, Plan: &v1.Plan{Generation: 1, Route: &v1.Route{Model: "m", Provider: "p", RouteRef: "p/m"}, Versions: &v1.Versions{Route: 1}, Budget: &v1.Budget{MaxRuns: 1024}, CauseId: "cause"}, Messages: []*v1.ModelMessage{{Id: "u", Role: "user", Content: strings.Repeat("long history", 4096)}}}
	j.Epoch, input.Epoch, input.Plan.Generation = generation, generation, generation
	tr := &turn{Service: s, j: j, input: input}
	if err := tr.restore(); err != nil {
		t.Fatal(err)
	}
	return tr
}
func reopenLocal(t testing.TB, tr *turn) *turn {
	t.Helper()
	path := tr.store.db.Path()
	if err := tr.store.db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := openJournal(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	tr.Service.store = db
	j, err := db.next(nil)
	if err != nil || j == nil {
		t.Fatal(err)
	}
	next := &turn{Service: tr.Service, j: j, input: &v1.AcquireResponse{}}
	if err = next.reload(); err != nil {
		t.Fatal(err)
	}
	if err = next.restore(); err != nil {
		t.Fatal(err)
	}
	return next
}

func addLocalRun(tr *turn, size int) {
	i := len(tr.state.Runs) + 1
	id := fmt.Sprintf("model-%d", i)
	tr.state.DispatchSeq++
	tr.state.Runs = append(tr.state.Runs, &v1.RunRecord{IterationNo: uint32(i), Inputs: tr.state.Pending, AttemptId: id, Response: &v1.ModelMessage{Id: id, Role: "assistant", Content: strings.Repeat("x", size)}})
	tr.state.Pending = nil
	tr.j.TraceSeq++
	tr.j.ViewSeq += 3
}
func TestSegmentsPersistWithFenceAndCleanOnCommit(t *testing.T) {
	tr := localJournal(t)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	prior := *tr.j
	tr.input.Plan.LeaseUntilMs = 456
	tr.contextJSON = `{"input":42}`
	addLocalRun(tr, 8192)
	tr.privateFrom = 1
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if err := tr.store.update(&prior, 0); !errors.Is(err, errSuperseded) {
		t.Fatal("stale dispatch advanced", err)
	}
	if err := tr.store.remove(&prior, ""); !errors.Is(err, errSuperseded) {
		t.Fatal("stale owner deleted checkpoint", err)
	}
	tr.state.Runs[0].ActionIds = []string{"a1"}
	a := &v1.Action{Proposal: &v1.Proposal{ActionId: "a1", IterationNo: 1, Call: &v1.ToolCall{Name: "lookup", Id: "call"}}, Status: "pending", Version: 1}
	tr.action(a)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	a = proto.CloneOf(a)
	a.Status = "approved"
	a.Version++
	tr.action(a)
	tr.state.Pending = []*v1.ModelMessage{{Role: "user", Content: "steer"}}
	tr.j.Seen++
	if err := tr.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	tr = reopenLocal(t, tr)
	if tr.input.Plan.LeaseUntilMs != 456 || tr.j.Phase != dispatched || tr.j.Seen != 2 || tr.j.TraceSeq != 1 || tr.privateFrom != 1 || len(tr.j.Resume) != 0 || tr.state.Pending[0].Content != "steer" || tr.contextJSON != `{"input":42}` || !proto.Equal(tr.input.Recovery.Actions[0], a) || tr.state.Runs[0].ActionIds[0] != "a1" {
		t.Fatal("bad restore")
	}
	tr.input.Plan = proto.CloneOf(tr.input.Plan)
	tr.input.Plan.Route.Model = "new"
	tr.input.Plan.Versions.Route++
	addLocalRun(tr, 200)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	tr = reopenLocal(t, tr)
	if tr.input.Plan.Route.Model != "new" || tr.state.Runs[1].IterationNo != 2 || tr.state.Runs[1].Inputs[0].Content != "steer" {
		t.Fatal("missed plan revision or pending input")
	}
	tr.j.Phase = notifying
	if err := tr.store.update(tr.j, 0); err != nil {
		t.Fatal(err)
	}
	if err := tr.store.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(segments).Bucket(tr.j.key()) != nil {
			return errors.New("leaked state")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
func TestSegmentCorruptionStopsRecovery(t *testing.T) {
	tr := localJournal(t)
	addLocalRun(tr, 20)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if err := tr.store.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(segments).Bucket(tr.j.key())
		key := partID('r', 0)
		data := slices.Clone(b.Get(key))
		data[len(data)-1] ^= 1
		return b.Put(key, data)
	}); err != nil {
		t.Fatal(err)
	}
	tr.input = &v1.AcquireResponse{}
	if !errors.Is(tr.reload(), errCorrupt) {
		t.Fatal("corrupt provider response accepted")
	}
}
func TestSegmentUpgradeFromFullSnapshot(t *testing.T) {
	tr := localJournal(t)
	addLocalRun(tr, 32)
	r, err := tr.recovery()
	if err != nil {
		t.Fatal(err)
	}
	tr.input.Recovery = r
	tr.j.Resume, err = wire.Marshal(tr.input)
	if err != nil {
		t.Fatal(err)
	}
	tr.j.Phase = running
	if err = tr.store.update(tr.j, 0); err != nil {
		t.Fatal(err)
	}
	tr = reopenLocal(t, tr)
	if err = tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	tr = reopenLocal(t, tr)
	if len(tr.j.Resume) != 0 || tr.j.RecordRevision != 1 || len(tr.state.Runs) != 1 || tr.state.Runs[0].Response.Content != strings.Repeat("x", 32) {
		t.Fatal("upgrade dropped history")
	}
}

func TestLongRunJournal(t *testing.T) {
	if testing.Short() {
		t.Skip("includes real syncs and reopen")
	}
	tr := localJournal(t)
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	var latencies []time.Duration
	var staged int
	for i := 1; i <= 816; i++ {
		addLocalRun(tr, 4096)
		w, err := tr.changes()
		if err != nil {
			t.Fatal(err)
		}
		if len(w.parts) != 2 {
			t.Fatalf("step %d rewrote %d segments", i, len(w.parts))
		}
		for _, p := range w.parts {
			staged += len(p.value)
		}
		start := time.Now()
		if err = tr.checkpoint(running); err != nil {
			t.Fatal(err)
		}
		latencies = append(latencies, time.Since(start))
		if i%60 == 0 {
			tr = reopenLocal(t, tr)
			if len(tr.state.Runs) != i || tr.j.TraceSeq != uint64(i) {
				t.Fatal("lost committed turn progress")
			}
		}
	}
	if staged > 816*4608 {
		t.Fatal("checkpoint grew with prefix", staged)
	}
	slices.Sort(latencies)
	size, _ := wire.Marshal(tr.state)
	t.Logf("iterations=816 reopens=13 payload=4096B writes=%dB final_recovery=%dB checkpoint p50=%s p95=%s p99=%s", staged, len(size), latencies[len(latencies)/2], latencies[len(latencies)*95/100], latencies[len(latencies)*99/100])
}
