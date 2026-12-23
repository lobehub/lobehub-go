package worker

import (
	"errors"
	"strings"
	"testing"
)

func TestCheckpointSurvivesServiceTokenRotation(t *testing.T) {
	old, _ := sharedFixture(t)
	addLocalRun(old, 128)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	expireOwner(t, old)
	cfg := old.cfg
	cfg.ServiceToken, cfg.PreviousServiceTokens = strings.Repeat("n", 32), []string{old.cfg.ServiceToken}
	next := &turn{Service: testScheduler(t, cfg)}
	if err := reloadOwner(t, next); err != nil {
		t.Fatal("a running turn was lost with the old token", err)
	}
	if len(next.state.Runs) != 1 {
		t.Fatal("lost progress", len(next.state.Runs))
	}
	// New state is signed with the new token only.
	if err := next.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	expireOwner(t, next)
	cfg.PreviousServiceTokens = nil
	final := &turn{Service: testScheduler(t, cfg)}
	if err := reloadOwner(t, final); err != nil {
		t.Fatal("rotated state still depends on the old token", err)
	}
}

func TestUnknownTokenCannotSignCheckpoint(t *testing.T) {
	old, _ := sharedFixture(t)
	if err := old.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	expireOwner(t, old)
	cfg := old.cfg
	cfg.ServiceToken, cfg.PreviousServiceTokens = strings.Repeat("n", 32), []string{strings.Repeat("z", 32)}
	if err := reloadOwner(t, &turn{Service: testScheduler(t, cfg)}); !errors.Is(err, errCorrupt) {
		t.Fatal("accepted a foreign signature", err)
	}
}

func TestPreviousServiceTokensAreValidated(t *testing.T) {
	_, cfg, _ := fixture(t)
	for _, bad := range []string{"short", " " + strings.Repeat("p", 32), cfg.GatewayToken} {
		next := cfg
		next.PreviousServiceTokens = []string{bad}
		if s, err := New(next); err == nil {
			_ = s.Shutdown(t.Context())
			t.Fatal("accepted an invalid previous token")
		}
	}
}
