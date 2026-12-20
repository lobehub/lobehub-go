package worker

import (
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"path/filepath"
	"testing"
)

func TestFairQueueKeepsFIFOAndBorrowsIdleSlots(t *testing.T) {
	s, err := openJournal(filepath.Join(t.TempDir(), "queue"), 16)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	for _, id := range []string{"a1", "a2", "a3", "b1", "b2", "c1"} {
		if err = s.enqueue(&v1.WakeRequest{TurnId: id, WorkspaceKey: id[:1], Generation: 1, AcceptedSeq: 1}); err != nil {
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
		active[string(j.key())] = true
		last = j.WorkspaceKey
		counts[last]++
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
