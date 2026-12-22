package worker

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type archiveStub struct {
	append func(*v1.TraceBatch) error
	seal   func(*v1.TraceSeal)
}

func (f archiveStub) Append(_ context.Context, r *connect.Request[v1.TraceBatch]) (*connect.Response[v1.TraceAck], error) {
	b := r.Msg
	err := f.append(b)
	if err != nil {
		if errors.Is(err, errShort) {
			return connect.NewResponse(&v1.TraceAck{Version: "2", State: "recording"}), nil
		}
		return nil, err
	}
	return connect.NewResponse(&v1.TraceAck{Version: "2", State: "recording", AcceptedSeq: b.Steps[len(b.Steps)-1].Seq}), nil
}
func (f archiveStub) Seal(_ context.Context, r *connect.Request[v1.TraceSeal]) (*connect.Response[v1.TraceAck], error) {
	f.seal(r.Msg)
	state := "ready"
	if r.Msg.Incomplete {
		state = "incomplete"
	}
	return connect.NewResponse(&v1.TraceAck{Version: "3", State: state, CoveredSeq: r.Msg.ExpectedSeq}), nil
}

var errShort = errors.New("short ack")

func traceSteps(t testing.TB, tr *turn, start, n int) {
	t.Helper()
	for i := start; i < start+n; i++ {
		tr.capture(&v1.TraceStep{Type: "call_tool", IterationNo: uint32(i), AttemptId: fmt.Sprint("attempt-", i)}, map[string]any{"result": i}, map[string]any{})
	}
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
}
func queueSeal(t testing.TB, tr *turn) {
	t.Helper()
	tr.input.Plan.TracePolicy = "full"
	tr.j.Reason = "done"
	if err := tr.finalize(); err != nil {
		t.Fatal(err)
	}
}
func queueStats(t testing.TB, tr *turn) (int, uint64, uint64) {
	t.Helper()
	var count int
	var size, lost uint64
	if err := tr.store.db.View(func(tx *bolt.Tx) error {
		q := tx.Bucket(tracePending)
		size = q.Sequence()
		lost = tx.Bucket(traceLoss).Sequence()
		return q.ForEach(func(k, v []byte) error { count++; return nil })
	}); err != nil {
		t.Fatal(err)
	}
	return count, size, lost
}
func retryNow(t *testing.T, tr *turn) {
	t.Helper()
	if err := tr.store.db.Update(func(tx *bolt.Tx) error {
		q := tx.Bucket(traceReady)
		k, v := q.Cursor().First()
		if k == nil {
			return errors.New("missing retry")
		}
		newKey, extra := dueKey(time.UnixMilli(1), k[8:]), bytes.Clone(v)
		if err := q.Delete(k); err != nil {
			return err
		}
		return q.Put(newKey, extra)
	}); err != nil {
		t.Fatal(err)
	}
}

// Exercise the deterministic due-time boundary without waiting through a
// batch window in each test. Error retries retain their real due timestamps.
func (s *Service) shipOne(ctx context.Context) bool {
	return s.shipDue(ctx, time.Now().Add(traceGatherWindow))
}

func drainArchive(t *testing.T, tr *turn) {
	t.Helper()
	for i := 0; tr.shipOne(t.Context()); i++ {
		if i > 512 {
			t.Fatal("archiver stuck")
		}
	}
	if count, size, _ := queueStats(t, tr); count != 0 || size != 0 {
		t.Fatal("leaked trace bytes", count, size)
	}
}

func TestArchivePreservesUnconfirmedBatchesAcrossRestart(t *testing.T) {
	tr := localJournal(t)
	traceSteps(t, tr, 1, 32)
	var first *v1.TraceBatch
	var received []uint64
	var sizes []int
	var tries int
	sealed := false
	tr.traces = archiveStub{
		append: func(b *v1.TraceBatch) error {
			tries++
			if tries == 1 {
				first = proto.CloneOf(b)
				return connect.NewError(connect.CodeUnavailable, errors.New("response lost"))
			}
			if tries <= 3 && !proto.Equal(b, first) {
				t.Error("retry changed unconfirmed batch")
			}
			if tries == 2 {
				return errShort
			}
			for _, s := range b.Steps {
				received = append(received, s.Seq)
			}
			sizes = append(sizes, len(b.Steps))
			return nil
		},
		seal: func(s *v1.TraceSeal) {
			if sealed || s.Incomplete || int(s.ExpectedSeq) != len(received) {
				t.Error("seal overtook originals")
			}
			sealed = true
		},
	}
	if !tr.shipOne(t.Context()) {
		t.Fatal("first attempt missing")
	}
	tr = reopenLocal(t, tr)
	traceSteps(t, tr, 33, 101)
	queueSeal(t, tr)
	retryNow(t, tr)
	if !tr.shipOne(t.Context()) {
		t.Fatal("missing retry")
	}
	if count, _, _ := queueStats(t, tr); count != 134 {
		t.Fatal("released on short ack", count)
	}
	retryNow(t, tr)
	drainArchive(t, tr)
	if !sealed || !slices.Equal(sizes, []int{32, 64, 37}) {
		t.Fatal("unexpected batch widths", sizes)
	}
	for i, seq := range received {
		if seq != uint64(i+1) {
			t.Fatal("unordered steps")
		}
	}
}

func TestArchiveIsolatesPoisonAndMarksGap(t *testing.T) {
	tr := localJournal(t)
	traceSteps(t, tr, 1, 64)
	traceSteps(t, tr, 65, 16)
	queueSeal(t, tr)
	var seen []uint64
	var sealed bool
	tr.traces = archiveStub{
		append: func(b *v1.TraceBatch) error {
			for _, s := range b.Steps {
				if s.Seq == 29 {
					return invalid("bad record")
				}
			}
			for _, s := range b.Steps {
				seen = append(seen, s.Seq)
			}
			return nil
		},
		seal: func(s *v1.TraceSeal) { sealed = s.Incomplete && s.Reason != "" && s.ExpectedSeq == 80 },
	}
	drainArchive(t, tr)
	if _, _, lost := queueStats(t, tr); lost != 1 || !sealed || len(seen) != 79 || slices.Contains(seen, 29) || !slices.IsSorted(seen) {
		t.Fatalf("unexpected result %d %v %v", lost, sealed, seen)
	}
}

func TestArchiveOutageDoesNotBlockOtherTurns(t *testing.T) {
	tr := localJournal(t)
	traceSteps(t, tr, 1, 1)
	slow, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fast := "another-turn"
	tr.traces = archiveStub{
		append: func(b *v1.TraceBatch) error {
			if b.OperationId != fast {
				close(slow)
				<-release
			}
			return nil
		},
		seal: func(s *v1.TraceSeal) {
			if s.OperationId != fast {
				t.Error("slow op sealed early")
			}
		},
	}
	go func() { defer close(done); tr.shipOne(t.Context()) }()
	await(t, slow)
	defer func() { close(release); await(t, done) }()
	tr.j.Operation = fast
	traceSteps(t, tr, 2, 2)
	queueSeal(t, tr)
	if !tr.shipOne(t.Context()) || !tr.shipOne(t.Context()) || tr.shipOne(t.Context()) {
		t.Fatal("blocked operation consumed other slots")
	}
	if count, _, _ := queueStats(t, tr); count != 1 {
		t.Fatal(count)
	}
}

func TestArchiveCapAllowsCommitAndReportsLostCapture(t *testing.T) {
	tr := localJournal(t)
	if err := tr.store.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(tracePending).SetSequence(traceLimit) }); err != nil {
		t.Fatal(err)
	}
	traceSteps(t, tr, 1, 2)
	if !tr.j.TraceIncomplete || tr.j.TraceSeq != 2 {
		t.Fatal("unrecorded overflow")
	}
	queueSeal(t, tr)
	if err := tr.store.remove(tr.j, ""); err != nil {
		t.Fatal(err)
	}
	if count, size, lost := queueStats(t, tr); count != 1 || size <= traceLimit || lost != 2 {
		t.Fatal(count, size, lost)
	}
	var incomplete bool
	tr.traces = archiveStub{seal: func(s *v1.TraceSeal) { incomplete = s.Incomplete }}
	if !tr.shipOne(t.Context()) || !incomplete {
		t.Fatal("missing terminal loss marker")
	}
}

func TestDeliveryUpgradesPendingV1WithoutHistoryScan(t *testing.T) {
	tr := localJournal(t)
	for i := 1; i <= 4; i++ {
		tr.capture(&v1.TraceStep{IterationNo: 1, Type: "call_llm"}, map[string]any{"iteration": i}, map[string]any{})
	}
	if err := tr.store.db.Update(func(tx *bolt.Tx) error {
		old := tx.Bucket(traceDue)
		for _, r := range tr.j.traceRecords {
			key := binary.BigEndian.AppendUint64(nil, 1)
			key = append(key, r.data[0])
			key = append(key, sum(r.data)...)
			if err := old.Put(key, r.data); err != nil {
				return err
			}
			if err := old.SetSequence(old.Sequence() + uint64(len(r.data))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tr.j.traceRecords = nil
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	queueSeal(t, tr)
	tr = reopenLocal(t, tr)
	var seen []uint64
	tr.traces = archiveStub{
		append: func(b *v1.TraceBatch) error {
			for _, s := range b.Steps {
				seen = append(seen, s.Seq)
			}
			return nil
		},
		seal: func(s *v1.TraceSeal) {
			if s.Incomplete || len(seen) != 4 {
				t.Fatal("incomplete migration")
			}
		},
	}
	drainArchive(t, tr)
	if !slices.Equal(seen, []uint64{1, 2, 3, 4}) {
		t.Fatal("lost migration", seen)
	}
}
