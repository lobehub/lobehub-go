package worker

import (
	"bytes"
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// These field numbers also identify records in durable binary checkpoints.
func TestIterationWire(t *testing.T) {
	const n = 816
	for _, tc := range []struct {
		message proto.Message
		tag     protowire.Number
	}{
		{&v1.StreamModelRequest{IterationNo: n}, 9},
		{&v1.RunRecord{IterationNo: n}, 1},
		{&v1.Proposal{IterationNo: n}, 10},
		{&v1.TraceStep{IterationNo: n}, 2},
	} {
		t.Run(string(proto.MessageName(tc.message)), func(t *testing.T) {
			want := protowire.AppendTag(nil, tc.tag, protowire.VarintType)
			want = protowire.AppendVarint(want, n)
			raw, err := wire.Marshal(tc.message)
			if err != nil || !bytes.Equal(raw, want) {
				t.Fatalf("wire bytes %x, want %x, err %v", raw, want, err)
			}

			raw, err = protojson.Marshal(tc.message)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]uint32
			if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != 1 || fields["iterationNo"] != n {
				t.Fatalf("unexpected iteration JSON %s, err %v", raw, err)
			}
		})
	}
}

// A model request and its tool share one iteration. The next request starts
// another, including after approval resumes the same turn on a new epoch.
func assertToolIterations(t *testing.T, h *planHost, output *v1.ModelResult) {
	t.Helper()
	first, second := output.Runs[0], output.Runs[1]
	if first.IterationNo != 1 || second.IterationNo != 2 || first.AttemptId == second.AttemptId {
		t.Fatal("incorrect committed iteration or attempt")
	}
	if p := h.action.Proposal; p.IterationNo != first.IterationNo || p.AttemptId != first.AttemptId {
		t.Fatal("tool lost its originating iteration")
	}
	for i, q := range h.input {
		want := output.Runs[min(i, 1)] // A cache miss resends the second request.
		if q.IterationNo != want.IterationNo || q.AttemptId != want.AttemptId {
			t.Fatalf("request %d lost its iteration or attempt", i)
		}
	}
	if h.waiting != nil {
		var delta v1.RecoveryDelta
		if err := proto.Unmarshal(h.waiting.Checkpoint, &delta); err != nil {
			t.Fatal(err)
		}
		if len(delta.Runs) != 1 || delta.Runs[0].IterationNo != first.IterationNo || delta.Runs[0].AttemptId != first.AttemptId {
			t.Fatal("park checkpoint lost the first iteration")
		}
	}
	want := []*v1.RunRecord{first, first, second}
	for _, step := range h.traces {
		if step.Seq == 0 || step.Seq > uint64(len(want)) || want[step.Seq-1] == nil {
			t.Fatalf("unexpected trace sequence %d", step.Seq)
		}
		record := want[step.Seq-1]
		want[step.Seq-1] = nil
		assertTraceIteration(t, step, record.IterationNo, record.AttemptId)
	}
}

func assertTraceIteration(t *testing.T, step *v1.TraceStep, iterationNo uint32, attemptID string) {
	t.Helper()
	var payload struct {
		StepIndex *uint64 `json:"stepIndex"`
		Loop      struct {
			IterationNo uint32 `json:"iterationNo"`
			AttemptID   string `json:"attemptId"`
		} `json:"loop"`
	}
	if err := json.Unmarshal(step.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if step.Seq == 0 || step.IterationNo != iterationNo || step.AttemptId != attemptID ||
		payload.StepIndex == nil || *payload.StepIndex != step.Seq-1 ||
		payload.Loop.IterationNo != step.IterationNo || payload.Loop.AttemptID != step.AttemptId {
		t.Fatalf("trace %d did not preserve iteration %d and attempt %s", step.Seq, iterationNo, attemptID)
	}
}
