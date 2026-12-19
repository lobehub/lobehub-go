package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Reproducible local measurements. No provider, network service or persistent
// application data is used. Every slice is a fresh OS process and journal.
// The only handoff input is the portable business recovery message.
type traceProfileInput struct {
	Start, End, Epoch int
	Final, Enabled    bool
	Recovery          []byte
}
type traceProfileOutput struct {
	PID                   int
	RestoreNS, DrainNS    int64
	Bytes, Steps, Batches int
	Capture, Checkpoint   []int64
	Projection            []int64
	Recovery              []byte
}

// Simulate the adapter using only the current provider input. Profile this
// separately from the real Go recorder. The actual adapter runs in TypeScript.
func profileProjection(t *testing.T, short *v1.StreamModelRequest, cached *v1.ProjectionCursor) *v1.RequestEvidence {
	t.Helper()
	e := &v1.RequestEvidence{Digest: short.PlanDigest, Disposition: "sent"}
	chain := fingerprint([]byte(`["loop.evidence.v1","p/m","m"]`))
	count, start := 0, 0
	if short.BaseDigest != "" {
		if !short.AcceptEvidenceDelta || cached.GetRequestDigest() != short.BaseDigest || cached.Count != short.RetainPrefix {
			t.Fatal("lost warm projection")
		}
		count, chain = int(cached.Count), cached.ProjectionDigest
		e.MessageBaseDigest, e.RetainedMessages = cached.RequestDigest, cached.Count
	}
	for i, m := range short.Messages {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		chain = fingerprint(append([]byte(chain), raw...))
		count++
		if c := short.EvidenceBase; short.AcceptEvidenceDelta && short.BaseDigest == "" && c.GetCount() == uint32(count) && c.ProjectionDigest == chain {
			e.MessageBaseDigest, e.RetainedMessages, start = c.RequestDigest, c.Count, i+1
		}
	}
	raw, err := json.Marshal(map[string]any{"model": "m", "messages": short.Messages[start:]})
	if err != nil {
		t.Fatal(err)
	}
	e.RequestJson = string(raw)
	e.ProjectionCursor = &v1.ProjectionCursor{Count: uint32(count), RequestDigest: e.Digest, ProjectionDigest: chain}
	return e
}

func TestTraceWorkerProcess(t *testing.T) {
	if os.Getenv("LOOP_PROFILE_SLICE") != "1" {
		t.Skip("profile subprocess")
	}
	in := traceProfileInput{}
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 16<<20)).Decode(&in); err != nil {
		t.Fatal(err)
	}
	tr := localJournal(t)
	tr.j.Epoch = uint64(in.Epoch)
	out := traceProfileOutput{PID: os.Getpid()}
	if in.Enabled {
		tr.input.Plan.TracePolicy = "full"
	}
	if in.Start > 0 {
		before := time.Now()
		tr.state = nil
		tr.input.Recovery = new(v1.Recovery)
		if err := proto.Unmarshal(in.Recovery, tr.input.Recovery); err != nil {
			t.Fatal(err)
		}
		if err := tr.restore(); err != nil {
			t.Fatal(err)
		}
		out.RestoreNS = time.Since(before).Nanoseconds()
		if len(tr.state.Runs) != in.Start || tr.tracePool != nil || len(tr.j.traceRecords) > 0 || len(tr.prefix) > 0 {
			t.Fatal("not a cold handoff")
		}
		if in.Enabled && (int(tr.j.TraceSeq) != in.Start || tr.traceList != fmt.Sprintf("list-%d", in.Start)) {
			t.Fatal("lost sequence at handoff")
		}
	}
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	// Freeze payload construction outside the capture timer. Each model adds
	// one unique 4096-byte answer. The first call in a new process has no
	// reusable adapter cache and must validate the prior rendered prefix.
	padding := strings.Repeat("x", 4088)
	var cached *v1.ProjectionCursor
	for i := in.Start + 1; i <= in.End; i++ {
		messages := tr.history()
		id := fmt.Sprintf("request-%d", i)
		req := &v1.StreamModelRequest{Plan: tr.input.Plan, PlanDigest: id, Messages: messages}
		short := tr.compactRequest(req)
		e := &v1.RequestEvidence{Digest: id, Disposition: "sent"}
		var projection int64
		if in.Enabled {
			before := time.Now()
			e = profileProjection(t, short, cached)
			projection = time.Since(before).Nanoseconds()
			if int(e.RetainedMessages) != i-1 || i > 1 && len(e.RequestJson) > 8192 {
				t.Fatal("unexpected history resend", i, e.RetainedMessages, len(e.RequestJson))
			}
			cached = e.ProjectionCursor
		}
		out.Projection = append(out.Projection, projection)
		tr.prefix, tr.prefixDigest = messages, id
		run := &v1.RunRecord{RunNo: uint32(i), AttemptId: id, RequestKey: id, Provider: "p", Model: "m", Digest: id, Response: &v1.ModelMessage{Id: id, Role: "assistant", Content: fmt.Sprintf("%08d%s", i, padding)}, FinishReason: "stop", StartedAtMs: int64(i) * 100, FinishedAtMs: int64(i)*100 + 5}
		start := time.Now()
		tr.traceModel(req, run, e)
		out.Capture = append(out.Capture, time.Since(start).Nanoseconds())
		if tr.j.TraceIncomplete {
			t.Fatal("dropped capture", i)
		}
		for _, r := range tr.j.traceRecords {
			out.Bytes += len(r.data)
		}
		tr.state.DispatchSeq++
		tr.state.Runs = append(tr.state.Runs, run)
		start = time.Now()
		if err := tr.checkpoint(running); err != nil {
			t.Fatal(err)
		}
		out.Checkpoint = append(out.Checkpoint, time.Since(start).Nanoseconds())
	}
	if !in.Final {
		recovery, err := tr.recovery()
		if err != nil {
			t.Fatal(err)
		}
		out.Recovery, err = wire.Marshal(recovery)
		if err != nil {
			t.Fatal(err)
		}
	} else if in.Enabled {
		queueSeal(t, tr)
	}
	// The sink was unavailable throughout execution. Drop the business job
	// first and then drain the remaining durable originals independently.
	if err := tr.store.remove(tr.j, ""); err != nil {
		t.Fatal(err)
	}
	sealed := false
	tr.traces = archiveStub{
		append: func(b *v1.TraceBatch) error {
			if b.Epoch != uint64(in.Epoch) {
				t.Fatal("batch crossed epochs")
			}
			for _, s := range b.Steps {
				out.Steps++
				if s.Seq != uint64(in.Start+out.Steps) || !bytes.Equal(sum(s.Payload), s.Digest) {
					t.Fatal("wrong payload or sequence")
				}
				if s.Seq > 1 && !bytes.Contains(s.Payload, []byte(fmt.Sprintf(`"base":"list-%d"`, s.Seq-1))) {
					t.Fatal("missing evidence parent", s.Seq)
				}
			}
			out.Batches++
			return nil
		},
		seal: func(s *v1.TraceSeal) {
			if s.Incomplete || s.ExpectedSeq != uint64(in.End) {
				t.Fatal("incomplete seal")
			}
			sealed = true
		},
	}
	start := time.Now()
	drainArchive(t, tr)
	out.DrainNS = time.Since(start).Nanoseconds()
	if sealed != (in.Enabled && in.Final) || in.Enabled && out.Steps != in.End-in.Start || !in.Enabled && out.Steps > 0 {
		t.Fatal("lost step or seal")
	}
	result, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("PROFILE_SLICE %s\n", result)
}

type timings struct {
	Sum, Mean, P50, P95, P99, Max float64
}

func sampleTimes(ns []int64) timings {
	if len(ns) == 0 {
		return timings{}
	}
	a := slices.Sorted(slices.Values(ns))
	var sum float64
	for _, n := range a {
		sum += float64(n) / 1e6
	}
	at := func(p int) float64 { return float64(a[(p*len(a)+99)/100-1]) / 1e6 }
	return timings{sum, sum / float64(len(a)), at(50), at(95), at(99), at(100)}
}
func profileTurn(t *testing.T, steps, repetition int, enabled bool) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	var capture, checkpoint, restore, drain, total, hot, cold []int64
	var projection, coldProjection, withProjection []int64
	var recovery []byte
	size, batches, transferred, epoch := 0, 0, 0, 0
	for start := 0; start < steps; {
		epoch++
		end := steps
		if steps == 816 {
			end = min(steps, start+60)
		}
		args, err := json.Marshal(traceProfileInput{Start: start, End: end, Enabled: enabled, Final: end == steps, Epoch: epoch, Recovery: recovery})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestTraceWorkerProcess$", "-test.v")
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"LOOP_PROFILE_SLICE=1", "GOMAXPROCS=2"}
		cmd.Stdin = bytes.NewReader(args)
		result, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("slice %d: %v %.900s", epoch, err, result)
		}
		_, body, ok := bytes.Cut(result, []byte("PROFILE_SLICE "))
		if !ok {
			t.Fatal("missing profile data")
		}
		body, _, _ = bytes.Cut(body, []byte("\n"))
		var out traceProfileOutput
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if seen[out.PID] {
			t.Fatal("expected fresh worker process")
		}
		seen[out.PID] = true
		capture = append(capture, out.Capture...)
		projection = append(projection, out.Projection...)
		checkpoint = append(checkpoint, out.Checkpoint...)
		for i, n := range out.Capture {
			total = append(total, n+out.Checkpoint[i])
			withProjection = append(withProjection, n+out.Checkpoint[i]+out.Projection[i])
			if i == 0 {
				cold = append(cold, n)
				coldProjection = append(coldProjection, out.Projection[i])
			} else {
				hot = append(hot, n)
			}
		}
		if start > 0 {
			restore = append(restore, out.RestoreNS)
		}
		drain = append(drain, out.DrainNS)
		size += out.Bytes
		batches += out.Batches
		transferred += len(out.Recovery)
		recovery = out.Recovery
		start = end
	}
	if len(total) != steps || steps == 816 && epoch != 14 {
		t.Fatal("incomplete profile")
	}
	value := map[string]any{"steps": steps, "repetition": repetition, "enabled": enabled, "handoffs": epoch - 1,
		"simulatedAdapterMs": sampleTimes(projection), "coldSimulatedAdapterMs": sampleTimes(coldProjection), "combinedMs": sampleTimes(withProjection),
		"bytes": size, "batches": batches, "recoveryBytes": transferred, "captureMs": sampleTimes(capture), "checkpointMs": sampleTimes(checkpoint),
		"totalMs": sampleTimes(total), "restoreMs": sampleTimes(restore), "drainMs": sampleTimes(drain), "warmCaptureMs": sampleTimes(hot), "coldCaptureMs": sampleTimes(cold)}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("TRACE_PROFILE %s", raw)
}

func TestTraceProfile(t *testing.T) {
	if os.Getenv("LOOP_TRACE_PROFILE") != "1" {
		t.Skip("requires subprocess and fsync profiling")
	}
	lengths := []int{3, 12, 50, 100, 200, 300, 400, 500, 552, 640, 816, 866, 980}
	if key := os.Getenv("LOOP_PROFILE_STEPS"); key != "" {
		n, err := strconv.Atoi(key)
		if err != nil || n < 1 || n > 1024 {
			t.Fatal("invalid length")
		}
		lengths = []int{n}
	}
	repeat := 3
	if key := os.Getenv("LOOP_PROFILE_REPEATS"); key != "" {
		n, err := strconv.Atoi(key)
		if err != nil || n < 1 || n > 20 {
			t.Fatal("invalid sample count")
		}
		repeat = n
	}
	for i := 0; i < repeat; i++ {
		for _, n := range lengths {
			profileTurn(t, n, i, i%2 == 0)
			profileTurn(t, n, i, i%2 != 0)
		}
	}
}
