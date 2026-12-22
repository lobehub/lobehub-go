package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// Every slice is a fresh process and journal. By default the only handoff
// input is a portable business recovery message. The optional Redis profile
// uses the same local fixture and fetches the signed prior epoch instead.
type traceProfileInput struct {
	Start, End, Epoch int
	Final, Enabled    bool
	Owner             *profileOwner
	Recovery          []byte
}
type traceProfileOutput struct {
	PID                   int
	RestoreNS, DrainNS    int64
	Bytes, Steps, Batches int
	Capture, Checkpoint   []int64
	Projection            []int64
	Network               profileNetwork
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
	tr := journalAt(t, uint64(in.Epoch))
	out := traceProfileOutput{PID: os.Getpid()}
	var meter *measureMirror
	if in.Owner != nil {
		meter = in.Owner.attach(t, tr)
		out.Network.Claim = tr.j.ClaimID
	}
	if in.Enabled {
		tr.input.Plan.TracePolicy = "full"
	}
	if in.Start > 0 {
		before := time.Now()
		tr.state = nil
		if meter != nil {
			if len(in.Recovery) != 0 {
				t.Fatal("out-of-band recovery")
			}
			meter.recover(t, tr, in.Start)
		} else {
			tr.input.Recovery = new(v1.Recovery)
			if err := proto.Unmarshal(in.Recovery, tr.input.Recovery); err != nil {
				t.Fatal(err)
			}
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
	if meter != nil {
		out.Network.Import = meter.take()
	}
	setup := time.Now()
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if meter != nil {
		if in.Start > 0 {
			// Simulate a successful host receipt only after a durable import.
			releaseProfileEpoch(t, tr, tr.j.TransferEpoch)
			tr.j.TransferEpoch, tr.j.TransferTrace = 0, 0
		}
		out.Network.SetupNS = time.Since(setup).Nanoseconds()
		out.Network.Setup = meter.take()
	}
	// Freeze payload construction outside the capture timer. Each model adds
	// one unique 4096-byte answer. The first call in a new process has no
	// reusable adapter cache and must validate the prior rendered prefix.
	padding := strings.Repeat("x", 4088)
	var cached *v1.ProjectionCursor
	for i := in.Start + 1; i <= in.End; i++ {
		if os.Getenv("LOOP_PROFILE_TEXT") == "varied" {
			padding = variedPadding(i)
		}
		messages := tr.history()
		id := fmt.Sprintf("request-%d", i)
		req := &v1.StreamModelRequest{IterationNo: uint32(i), Plan: tr.input.Plan, PlanDigest: id, Messages: messages}
		if meter != nil {
			tr.j.Attempt = id
			before := time.Now()
			if err := tr.checkpoint(dispatched); err != nil {
				t.Fatal(err)
			}
			out.Network.DispatchNS = append(out.Network.DispatchNS, time.Since(before).Nanoseconds())
		}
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
		run := &v1.RunRecord{IterationNo: req.IterationNo, AttemptId: id, RequestKey: id, Provider: "p", Model: "m", Digest: id, Response: &v1.ModelMessage{Id: id, Role: "assistant", Content: fmt.Sprintf("%08d%s", i, padding)}, FinishReason: "stop", StartedAtMs: int64(i) * 100, FinishedAtMs: int64(i)*100 + 5}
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
	if meter != nil {
		out.Network.Steps = meter.take()
	}
	if !in.Final && meter == nil {
		recovery, err := tr.recovery()
		if err != nil {
			t.Fatal(err)
		}
		out.Recovery, err = wire.Marshal(recovery)
		if err != nil {
			t.Fatal(err)
		}
	} else if in.Final && in.Enabled {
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
				if s.Seq != uint64(in.Start+out.Steps) || s.IterationNo != uint32(in.Start+out.Steps) || !bytes.Equal(sum(s.Payload), s.Digest) {
					t.Fatal("wrong payload or sequence")
				}
				if s.Seq > 1 && !bytes.Contains(s.Payload, []byte(fmt.Sprintf(`"base":"list-%d"`, s.Seq-1))) {
					t.Fatal("missing evidence parent", s.Seq)
				}
			}
			writeTraceFixture(t, fmt.Sprintf("batch-%06d.pb", b.Steps[0].Seq), b)
			out.Batches++
			return nil
		},
		seal: func(s *v1.TraceSeal) {
			if s.Incomplete || s.ExpectedSeq != uint64(in.End) {
				t.Fatal("incomplete seal")
			}
			writeTraceFixture(t, "seal.pb", s)
			sealed = true
		},
	}
	start := time.Now()
	drainArchive(t, tr)
	out.DrainNS = time.Since(start).Nanoseconds()
	if meter != nil {
		out.Network.Drain = meter.take()
		checkMirrorDrain(t, tr, in.Final)
	}
	if sealed != (in.Enabled && in.Final) || in.Enabled && out.Steps != in.End-in.Start || !in.Enabled && out.Steps > 0 {
		t.Fatal("lost step or seal")
	}
	result, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("PROFILE_SLICE %s\n", result)
}

// A deterministic second distribution for object-storage measurements.
// Preserve the exact byte count while avoiding runs of a repeated character.
func variedPadding(step int) string {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_"
	r := rand.New(rand.NewPCG(31, uint64(step)))
	var body [4088]byte
	for i := range body {
		body[i] = alphabet[r.IntN(len(alphabet))]
	}
	return string(body[:])
}

// Explicit opt-in only. The data is the synthetic sender's exact wire
// format, so the real host can measure ingestion, lookup and export.
func writeTraceFixture(t *testing.T, name string, message proto.Message) {
	t.Helper()
	dir := os.Getenv("LOOP_TRACE_BATCH_OUT")
	if dir == "" {
		return
	}
	data, err := wire.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.Write(data)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatal(writeErr, closeErr)
	}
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
	var outDir string
	if dir := os.Getenv("LOOP_PROFILE_BATCH_DIR"); dir != "" && enabled && repetition == 0 {
		outDir, err = filepath.Abs(filepath.Join(dir, strconv.Itoa(steps)))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.Mkdir(outDir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	var owner *profileOwner
	var profile profileNetwork
	var setup []int64
	if os.Getenv("LOOP_PROFILE_SHARED") == "1" {
		owner = &profileOwner{ServiceKey: newID(), Deployment: "profile-" + newID()}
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
		args, err := json.Marshal(traceProfileInput{Start: start, End: end, Enabled: enabled, Final: end == steps, Epoch: epoch, Owner: owner, Recovery: recovery})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestTraceWorkerProcess$", "-test.v")
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"LOOP_PROFILE_SLICE=1", "GOMAXPROCS=2"}
		if os.Getenv("LOOP_PROFILE_TEXT") == "varied" {
			cmd.Env = append(cmd.Env, "LOOP_PROFILE_TEXT=varied")
		}
		if outDir != "" {
			cmd.Env = append(cmd.Env, "LOOP_TRACE_BATCH_OUT="+outDir)
		}
		if owner != nil {
			cmd.Env = append(cmd.Env, "LOOP_TEST_REDIS_URL="+mirrorTestEndpoint(t))
		}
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
		m := out.Network
		if owner != nil {
			if m.Claim == "" || len(m.DispatchNS) != end-start || len(out.Recovery) != 0 ||
				(start > 0 && (m.Import.Received == 0 || m.Import.Commands < 2 || m.Import.Commands > 3)) ||
				m.Steps.Commands != uint64(2*(end-start)) {
				t.Fatal("inconsistent mirror profile", m.Steps, m.Import)
			}
			owner.PriorClaim = m.Claim
			profile.Import.add(m.Import)
			profile.Setup.add(m.Setup)
			profile.Steps.add(m.Steps)
			profile.Drain.add(m.Drain)
			setup = append(setup, m.SetupNS)
			profile.DispatchNS = append(profile.DispatchNS, m.DispatchNS...)
		}
		capture = append(capture, out.Capture...)
		projection = append(projection, out.Projection...)
		checkpoint = append(checkpoint, out.Checkpoint...)
		for i, n := range out.Capture {
			if owner != nil {
				n += m.DispatchNS[i]
			}
			total = append(total, n+out.Checkpoint[i])
			withProjection = append(withProjection, n+out.Checkpoint[i]+out.Projection[i])
			if i == 0 {
				cold = append(cold, out.Capture[i])
				coldProjection = append(coldProjection, out.Projection[i])
			} else {
				hot = append(hot, out.Capture[i])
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
	if owner != nil {
		value["mirror"] = map[string]any{
			"import": profile.Import, "setup": profile.Setup, "steps": profile.Steps, "drain": profile.Drain,
			"dispatchMs": sampleTimes(profile.DispatchNS), "setupMs": sampleTimes(setup),
		}
	}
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
