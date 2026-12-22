package worker

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/execution"
)

func TestTraceTimingsFrozenBeforeRetirement(t *testing.T) {
	ctx := t.Context()
	s, archive := traceFixture(t)
	db, d := s.store.db, s.diagnostics
	const op = "op-timing"
	records := execution.Store{DB: db, Deployment: s.cfg.DeploymentID}
	mutation := &v1.ExecutionMutation{TurnId: op}
	for _, i := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 64, 129} {
		id := fmt.Sprintf("a-%d", i)
		raw := fmt.Sprintf(`{"turnId":"op-timing","attemptId":%q,"iterationNo":%d,"epoch":1,"model":"test-model","provider":"test-api","status":"completed","createdAt":"2025-01-01T00:00:00.001Z","completedAt":"2025-01-01T00:00:00.009Z","upstreamId":"private","usage":{"tokens":42},"timing":{"firstUsefulAtMs":1735689600003,"firstTextAtMs":-1,"providerCompletedAtMs":1e309,"other":500,"grant":"private"}}`, id, i)
		switch i {
		case 1:
			raw = strings.Replace(raw, `"status":"completed"`, `"status":"failed"`, 1)
		case 2:
			raw = "{"
		case 4:
			raw = strings.Replace(raw, op, "other", 1)
		case 5:
			raw = strings.Replace(raw, `"epoch":1`, `"epoch":2`, 1)
		case 6:
			raw = strings.Repeat("x", 65537)
		case 7:
			raw = strings.Replace(raw, `"provider":"test-api"`, `"provider":{"nested":"private"}`, 1)
		case 8:
			raw = strings.Replace(raw, `"status":"completed"`, `"status":"other"`, 1)
		case 9:
			raw = strings.Replace(raw, `"iterationNo":9`, `"iterationNo":10`, 1)
		case 10:
			raw = strings.Replace(raw, id, "different-attempt", 1)
		case 11:
			raw = strings.Replace(raw, `"createdAt":"2025-01-01T00:00:00.001Z"`, `"createdAt":"invalid"`, 1)
		case 12:
			raw = strings.Replace(raw, `"createdAt":"2025-01-01T00:00:00.001Z",`, "", 1)
		}
		mutation.Records = append(mutation.Records, &v1.ExecutionRecord{Collection: "model", Id: id, Data: []byte(raw)})
	}
	registered, err := records.Mutate(ctx, connect.NewRequest(mutation))
	if err != nil {
		t.Fatal(err)
	}
	stageTraceFixture(t, s, op, 130)
	key := s.store.keys(op)[0]
	if db.HGet(ctx, key, "phase").Val() != "notifying" || db.HExists(ctx, d.keys(op)[0], "loss").Val() {
		t.Fatal("optional timing damaged checkpoint or spool")
	}
	for _, item := range db.LRange(ctx, d.keys(op)[1], 0, -1).Val() {
		if strings.Contains(item, "private") || strings.Contains(item, "tokens") || strings.Contains(item, "upstreamId") {
			t.Fatal("private execution fields in spool")
		}
	}
	archive.fail = true
	if err := d.ship(ctx, op); err == nil {
		t.Fatal("missing upload failure")
	}
	// The second worker will not have access to the execution records.
	if err := db.Del(ctx, key+":records", key+":recordIndex", key+":revision").Err(); err != nil {
		t.Fatal(err)
	}
	archive.fail = false
	replacement := newDiagnostics(s, archive)
	dueNow(t, replacement, op, 3)
	var first *v1.TracePublication
	for i := 1; i <= 3; i++ {
		if err := replacement.ship(ctx, op); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			first = readPublication(t, replacement, op)
		}
	}
	pub := readPublication(t, replacement, op)
	if pub.State != "ready" || pub.CoveredSeq != 130 || pub.Revision != 3 || pub.ExportKey != pub.Root+"snapshot.json.zst" {
		t.Fatal("incomplete snapshot", pub)
	}
	a := &recordingStore{testTraceArchive: testTraceArchive{objects: archive.objects}}
	doc := a.manifest(t, pub)
	if doc.AttemptCount != 130 || len(doc.AttemptPages) != 2 || a.manifest(t, first).AttemptCount != 64 {
		t.Fatal("incorrect model count")
	}
	for _, base := range []uint64{1, 129} {
		var page map[uint64]traceTiming
		key := pub.Root + "directory-" + doc.AttemptPages[base] + ".json.zst"
		raw := a.decode(t, key, &page)
		if bytes.Contains(raw, []byte("private")) {
			t.Fatal("private data published")
		}
		if base == 1 {
			if len(page) != 4 || page[1].Status != "failed" || page[3].Attempt != "a-3" || page[64].Attempt != "a-64" || page[12].Reserved != registered.Msg.Items[0].WrittenAtMs {
				t.Fatalf("sparse timing positions shifted: %+v", page)
			}
		} else if len(page) != 1 || page[129].Attempt != "a-129" {
			t.Fatal("wrong page crossing")
		}
		row := page[base]
		if row.Reserved != 1735689600001 || row.Completed != 1735689600009 || len(row.Timing) != 1 || row.Timing["firstUsefulAtMs"] != 1735689600003 {
			t.Fatalf("timing changed: %+v", row)
		}
	}
}

func TestTraceTimingsSkipToolsAndKeepRetries(t *testing.T) {
	a, u := manifestFixture()
	u.Timings = map[uint64]traceTiming{}
	for n := 1; n <= 3; n++ {
		b := traceFixtureBatch(t, u, n, nil)
		s := b.Steps[0]
		s.Payload = bytes.ReplaceAll(s.Payload, []byte(fmt.Sprintf(`"iterationNo":%d`, n)), []byte(`"iterationNo":1`))
		s.IterationNo = 1
		if n == 2 {
			s.Type = "call_tool"
			s.Payload = bytes.ReplaceAll(s.Payload, []byte("call_llm"), []byte("call_tool"))
		}
		s.Digest = sum(s.Payload)
		u.Timings[s.Seq] = traceTiming{Attempt: s.AttemptId, Iteration: 1, Epoch: u.Epoch, Status: "failed", Reserved: 1, Model: "m", Provider: "p"}
		u.Batches = append(u.Batches, b)
	}
	original := writeFixture(t, a, u)
	u.Previous = original
	next := writeFixture(t, a, u)
	before, after := a.manifest(t, original), a.manifest(t, next)
	if after.AttemptCount != 2 || after.AttemptPages[1] != before.AttemptPages[1] {
		t.Fatal("retry or replay shifted attempt ordinals")
	}
	var entries map[int]traceTiming
	a.decode(t, u.Root+"directory-"+after.AttemptPages[1]+".json.zst", &entries)
	if len(entries) != 2 || entries[1].Attempt != "a-1" || entries[2].Attempt != "a-3" {
		t.Fatal("tool or retry changed the attempt sequence")
	}
}
