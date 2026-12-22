package worker

import (
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestRenewalIsAnchoredAcrossModelAndActionBoundaries(t *testing.T) {
	now := time.Now()
	active := &turn{input: &v1.AcquireResponse{Plan: &v1.Plan{LeaseUntilMs: now.Add(15 * time.Minute).UnixMilli()}}}
	if active.nextRenewal() > 0 {
		t.Fatal("recovered work must sync before dispatch")
	}
	active.renewBy = now.Add(renewInterval)
	if wait := active.nextRenewal(); wait <= time.Minute || wait > 90*time.Second {
		t.Fatal(wait)
	}
	active.renewBy = now.Add(3 * time.Second)
	if wait := active.nextRenewal(); wait > 3*time.Second {
		t.Fatal(wait)
	}
	active.input.Plan.LeaseUntilMs = now.Add(29 * time.Second).UnixMilli()
	if wait := active.nextRenewal(); wait <= 0 {
		t.Fatal("stale host lease overrode Redis renewal")
	}
}
