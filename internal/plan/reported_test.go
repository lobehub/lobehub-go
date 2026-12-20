package plan

import (
	"errors"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func TestRepairTargetUsesReportedInputAndKeepsRawPlan(t *testing.T) {
	for _, test := range []struct {
		name             string
		limit            *ReportedLimit
		previous, target uint64
	}{
		{"no counts", nil, 1000, 800},
		{"separate input", &ReportedLimit{Input: 2000, Limit: 1000, Scope: "input"}, 1000, 495},
		{"shared context", &ReportedLimit{Input: 2000, Limit: 1100, Scope: "context"}, 1000, 495},
		{"small miss", &ReportedLimit{Input: 1001, Limit: 1000, Scope: "input"}, 1000, 989},
		{"unrelated limit", &ReportedLimit{Input: 900, Limit: 1000, Scope: "input"}, 1000, 800},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := &v1.Plan{Route: &v1.Route{Provider: "test", Model: "m", ContextWindow: 8192, ReservedOutput: 100}}
			history := []*v1.ModelMessage{{Role: "user", Id: "pinned", Content: strings.Repeat("a", 4000)}}
			original := proto.CloneOf(p)
			out, err := new(Compiler).Compile(Input{Plan: p, History: history, Repair: 1, Previous: test.previous, Reported: test.limit})
			var over *BudgetError
			if !errors.As(err, &over) || over.Limit != test.target || over.LargestKind != "exchange" || over.Required != out.Estimate.Input {
				t.Fatalf("unexpected target %v", err)
			}
			if !proto.Equal(p, original) || len(history[0].Content) != 4000 {
				t.Fatal("repair changed original input")
			}
		})
	}
}

func TestHardLimitFeedbackExcludesCompressionThreshold(t *testing.T) {
	p := &v1.Plan{Route: &v1.Route{Provider: "test", Model: "m", ContextWindow: 2048, ReservedOutput: 1024, CompressionThreshold: proto.Uint64(300)}}
	out, err := new(Compiler).Compile(Input{Plan: p, System: strings.Repeat("a", 6000)})
	var over *BudgetError
	if !errors.As(err, &over) || over.Limit != 1024 || over.Largest != 1500 || over.LargestKind != "system" || over.Required != out.Estimate.Input {
		t.Fatal("reported trigger rather than budget", err)
	}
}
