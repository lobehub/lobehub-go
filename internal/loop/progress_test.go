package loop

import (
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Fixed arguments are normal for polling a job, so the same call and the same
// result are allowed as often as in the legacy runtime.
func TestRepeatedCallLimit(t *testing.T) {
	d := new(v1.RecoveryDelta)
	pending := []*v1.Action{{Status: "completed", Receipt: &v1.Receipt{Status: "completed", ResultDigest: []byte("running")}}}
	for n := 1; n <= 20; n++ {
		if got := RecordProgress(d, []string{"status"}, pending, nil); got != (n == 20) {
			t.Fatalf("round %d: stopped %v", n, got)
		}
	}
}

func TestLimitedCallsStopEarlier(t *testing.T) {
	d := new(v1.RecoveryDelta)
	for n := 1; n <= 3; n++ {
		if got := RecordProgress(d, []string{string(rune('a' + n))}, []*v1.Action{{Status: "limited"}}, nil); got != (n == 3) {
			t.Fatalf("round %d: stopped %v", n, got)
		}
	}
}
