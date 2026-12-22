package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// A crash just before Commit must recover both the dispatch result and
// exact request. A second write of the unsealed business state is redundant.
func TestSealedResponseAndCommitShareOneDurableBoundary(t *testing.T) {
	tr := localJournal(t)
	tr.input.Plan.TracePolicy = "full"
	tr.j.Attempt = "m1"
	if err := tr.checkpoint(dispatched); err != nil {
		t.Fatal(err)
	}
	before := tr.j.RecordRevision
	addLocalRun(tr, 512)
	tr.j.TraceSeq = 0
	tr.capture(&v1.TraceStep{IterationNo: 1, Type: "call_llm"}, map[string]any{}, map[string]any{})
	tr.state.NextIntent = "finish"
	if err := tr.seal(t.Context()); err != nil {
		t.Fatal(err)
	}
	if tr.j.RecordRevision != before+1 || tr.j.Phase != committing || len(tr.j.Commit) == 0 {
		t.Fatal("unexpected boundary")
	}
	cold := reopenLocal(t, tr)
	if cold.j.Phase != committing || !bytes.Equal(cold.j.Commit, tr.j.Commit) || cold.state.NextIntent != "finish" || len(cold.state.Runs) != 1 {
		t.Fatal("partial checkpoint")
	}
	msg := new(v1.CommitRequest)
	if err := proto.Unmarshal(cold.j.Commit, msg); err != nil {
		t.Fatal(err)
	}
	result := msg.GetResult()
	if len(result.GetRuns()) != 1 || !proto.Equal(result.Runs[0], cold.state.Runs[0]) || result.TraceSeq != 1 || result.TraceSealStatus != "done" || msg.SeenSeq != cold.j.Seen {
		t.Fatal("commit must represent the recovered response")
	}
	data, err := wire.Marshal(result)
	if err != nil || !bytes.Equal(sum(data), msg.Digest) {
		t.Fatal("commit digest mismatch")
	}
	if count, _, _ := queueStats(t, cold); count != 1 {
		t.Fatal("durable evidence missing")
	}
}

func TestCommitBindsOnlyCompleteProducerCaptures(t *testing.T) {
	for _, tc := range []struct {
		name                string
		seq                 uint64
		incomplete, missing bool
		status              string
	}{
		{"complete", 3, false, false, "done"},
		{"lost input", 3, true, false, ""},
		{"missing checkpoint", 3, false, true, ""},
		{"empty", 0, false, false, ""},
		{"stale range", 2, false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := &job{Extended: true, TraceSeq: 3, TraceIncomplete: tc.incomplete, MissingCheckpoint: tc.missing}
			result := &v1.ModelResult{TraceSeq: tc.seq, TraceSealStatus: "stale"}
			if err := stageCommit(j, result); err != nil {
				t.Fatal(err)
			}
			msg := new(v1.CommitRequest)
			if err := proto.Unmarshal(j.Commit, msg); err != nil {
				t.Fatal(err)
			}
			if msg.GetResult().GetTraceSealStatus() != tc.status {
				t.Fatal("invalid producer seal")
			}
		})
	}
}

func scheduled(t *testing.T, tr *turn) time.Time {
	t.Helper()
	var value int64
	if err := tr.store.db.View(func(tx *bolt.Tx) error {
		ready := tx.Bucket(traceReady)
		cursor := ready.Cursor()
		k, _ := cursor.First()
		if len(k) != 8+sha256.Size {
			t.Fatal("missing schedule")
		}
		value = int64(binary.BigEndian.Uint64(k))
		if k, _ = cursor.Next(); k != nil {
			t.Fatal("duplicate schedule")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return time.UnixMilli(value)
}

func TestArchiveCoalescesUntilParkOrTerminalAndPreservesRetryDeadline(t *testing.T) {
	for _, p := range []phase{parking, committing, notifying} {
		t.Run(string(p), func(t *testing.T) {
			tr := localJournal(t)
			start := time.Now().Truncate(time.Millisecond)
			traceSteps(t, tr, 1, 1)
			first := scheduled(t, tr)
			if first.Before(start.Add(traceGatherWindow)) {
				t.Fatal("shortened initial window")
			}
			tr = reopenLocal(t, tr)
			traceSteps(t, tr, 2, 2)
			if scheduled(t, tr) != first || tr.shipDue(t.Context(), first.Add(-time.Millisecond)) {
				t.Fatal("window moved or sent early")
			}
			tr.j.Phase = p
			if err := tr.store.update(tr.j, 0); err != nil {
				t.Fatal(err)
			}
			due := scheduled(t, tr)
			if !due.Before(first) || due.Before(start.Add(traceTerminalDelay)) || tr.shipDue(t.Context(), due.Add(-time.Millisecond)) {
				t.Fatal("terminal priority missing")
			}
			attempts := 0
			tr.traces = archiveStub{append: func(b *v1.TraceBatch) error {
				attempts++
				if len(b.Steps) != 3 {
					t.Fatal("unexpected batch size")
				}
				if attempts == 1 {
					return errShort
				}
				return nil
			}}
			if !tr.shipDue(t.Context(), due) {
				t.Fatal("batch not due")
			}
			retry := scheduled(t, tr)
			if err := tr.store.update(tr.j, 0); err != nil {
				t.Fatal(err)
			}
			if scheduled(t, tr) != retry || tr.shipDue(t.Context(), retry.Add(-time.Millisecond)) {
				t.Fatal("retry lost its backoff")
			}
			if !tr.shipDue(t.Context(), retry) || attempts != 2 {
				t.Fatal("missing retry")
			}
			if count, _, _ := queueStats(t, tr); count != 0 {
				t.Fatal("leaked records")
			}
			if err := tr.store.db.View(func(tx *bolt.Tx) error {
				for _, name := range [][]byte{traceReady, traceGathering} {
					if k, _ := tx.Bucket(name).Cursor().First(); k != nil {
						t.Fatal("stale index")
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
