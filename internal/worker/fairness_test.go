package worker

import (
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"testing"
)

func TestFairQueueKeepsFIFOAndBorrowsIdleSlots(t *testing.T) {
	s := testScheduler(t, Config{}).store
	var err error
	for _, id := range []string{"a1", "a2", "a3", "b1", "b2", "c1"} {
		if err = s.start(t.Context(), &v1.WakeRequest{EventId: "admit", TurnId: id, WorkspaceKey: id[:1], Generation: 1, AcceptedSeq: 1}, dispatchPlan(), id); err != nil {
			t.Fatal(err)
		}
	}
	active := map[string]bool{}
	counts := map[string]int{}
	last := ""
	for _, want := range []string{"a1", "b1", "c1", "a2", "b2", "a3"} {
		j, err := s.nextFair(active, counts, last)
		if err != nil || j == nil || j.Turn != want {
			t.Fatalf("want %s, got %v, %v", want, j, err)
		}
		active[j.Turn] = true
		last = j.WorkspaceKey
		counts[last]++
		if err = s.retry(j, 0); err != nil {
			t.Fatal(err)
		}
	}
	// A single slot should not drain a1..a3 before b1 gets to run.
	j, err := s.nextFair(nil, nil, "a")
	if err != nil || j.Turn != "b1" {
		t.Fatalf("rotation %v: %v", j, err)
	}
	j, err = s.nextFair(nil, nil, "b")
	if err != nil || j.Turn != "c1" {
		t.Fatalf("third rotation %v: %v", j, err)
	}
}
