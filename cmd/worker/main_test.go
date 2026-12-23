package main

import (
	"testing"
	"time"
)

func TestShutdownGrace(t *testing.T) {
	for raw, want := range map[string]time.Duration{"": 10 * time.Minute, "45s": 45 * time.Second, "20m": 20 * time.Minute} {
		if got, err := shutdownGrace(raw); err != nil || got != want {
			t.Fatal("wrong grace period", raw, got, err)
		}
	}
	for _, raw := range []string{"0s", "-1m", "30"} {
		if _, err := shutdownGrace(raw); err == nil {
			t.Fatal("accepted", raw)
		}
	}
}
