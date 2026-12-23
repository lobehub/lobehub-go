package worker

import (
	"testing"

	"connectrpc.com/connect"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestExpiredCallIsExplained(t *testing.T) {
	a := &v1.Action{Status: "expired", Proposal: &v1.Proposal{ActionId: "a"}}
	if text, _ := actionOutput(a); text != "No answer was received in time, so this request expired and the run was stopped." {
		t.Fatalf("the model received %q", text)
	}
	a.DecisionContent = "host explanation"
	if text, _ := actionOutput(a); text != "host explanation" {
		t.Fatalf("lost the explanation: %q", text)
	}
}

// User text enters through the message history. Commands with a body have no
// sender, and accepting one would bypass the checks on that path.
func TestAppendRejectsMessageBodies(t *testing.T) {
	_, s, _ := newPlanHost(t, "")
	for _, kind := range []string{"parent", "instruction"} {
		_, err := s.Append(t.Context(), connect.NewRequest(&v1.AppendRequest{TurnId: "t", Command: &v1.Command{CommandId: "c-" + kind, Kind: kind, MessageId: "m", Text: "do this"}}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", kind, err)
		}
	}
}
