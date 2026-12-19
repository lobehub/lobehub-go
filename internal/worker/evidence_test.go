package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func TestEvidenceSuffixes(t *testing.T) {
	tr := localJournal(t)
	tr.input.Plan.TracePolicy = "full"
	msgs := tr.input.Messages
	const baseline = "baseline-never-repeated"
	msgs[0].Content = baseline + strings.Repeat("x", 128<<10)
	var total int
	for i := 1; i <= 816; i++ {
		digest := fmt.Sprint("digest-", i)
		req := &v1.StreamModelRequest{PlanDigest: digest, Plan: tr.input.Plan, Messages: msgs, SystemRole: "system"}
		sent := tr.compactRequest(req)
		suffix := fmt.Sprintf(`{"role":"assistant","content":"value-%d"}`, i)
		e := &v1.RequestEvidence{Digest: digest, Disposition: "sent"}
		if i == 1 {
			if sent.AcceptEvidenceDelta {
				t.Fatal("negotiated without baseline")
			}
			suffix = `{"role":"system","content":"system"},{"role":"user","content":"` + msgs[0].Content + `"}`
		} else {
			if !sent.AcceptEvidenceDelta || len(sent.Messages) != 1 || int(sent.RetainPrefix) != i-1 {
				t.Fatal("request was not compacted", i)
			}
			e.RetainedMessages = uint32(i)
			e.MessageBaseDigest = sent.BaseDigest
		}
		e.RequestJson = `{"temperature":0,"model":"model","messages":[` + suffix + `]}`
		tr.prefix, tr.prefixDigest = msgs, digest
		run := &v1.RunRecord{RunNo: uint32(i), AttemptId: digest, Response: &v1.ModelMessage{Role: "assistant", Content: fmt.Sprint("value-", i+1)}}
		tr.traceModel(req, run, e)
		if tr.j.TraceIncomplete || len(tr.j.traceRecords) != 1 {
			t.Fatal("lost capture", i)
		}
		var batch v1.TraceBatch
		if err := proto.Unmarshal(tr.j.traceRecords[0].data[1:], &batch); err != nil {
			t.Fatal(err)
		}
		payload := batch.Steps[0].Payload
		if i > 1 {
			if len(payload) > 2048 || bytes.Contains(payload, []byte(baseline)) || !bytes.Contains(payload, []byte(fmt.Sprintf(`"base":"list-%d"`, i-1))) {
				t.Fatal("history copied or missing parent", i, len(payload))
			}
			total += len(payload)
		}
		var step struct {
			ContextEngine struct {
				Pool      map[string]json.RawMessage
				OutputRef string
			}
		}
		if err := json.Unmarshal(payload, &step); err != nil {
			t.Fatal(err)
		}
		if len(step.ContextEngine.Pool[step.ContextEngine.OutputRef]) == 0 || tr.traceCount != i+1 {
			t.Fatal("invalid list head")
		}
		tr.j.traceRecords = nil
		msgs = append(msgs, run.Response)
	}
	t.Logf("diagnostic bytes for 815 suffixes: %d, mean %.1f", total, float64(total)/815)
	// Reacquisition starts a full projection, without reading trace data.
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	cold := reopenLocal(t, tr)
	if cold.j.TraceSeq != 816 || cold.traceCount != 0 || cold.traceList != "" || cold.tracePool != nil {
		t.Fatal("diagnostics leaked into execution checkpoint")
	}
}

func TestNeverAttachAStaleEvidenceBase(t *testing.T) {
	tr := localJournal(t)
	tr.input.Plan.TracePolicy = "full"
	req := &v1.StreamModelRequest{Plan: tr.input.Plan, PlanDigest: "attempt", Messages: tr.input.Messages}
	for _, e := range []*v1.RequestEvidence{
		{Digest: "attempt", MessageBaseDigest: "other", RetainedMessages: 1, RequestJson: `{"messages":[]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 2, RequestJson: `{"messages":[]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 1, RequestJson: `{"messages":[{}]}`},
		{Digest: "attempt", MessageBaseDigest: "base", RetainedMessages: 1},
		{Digest: "attempt", RequestJson: `{"messages":null}`},
		{Digest: "attempt", RequestJson: `{"messages":"bad"}`},
	} {
		tr.traceDigest, tr.traceCount, tr.traceList = "base", 1, "list-0"
		tr.j.TraceIncomplete = false
		tr.traceModel(req, &v1.RunRecord{RunNo: 1, Response: &v1.ModelMessage{}}, e)
		if !tr.j.TraceIncomplete || tr.traceDigest != "" || tr.traceList != "" {
			t.Error("stale evidence accepted")
		}
	}
}
