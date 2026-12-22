package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/klauspost/compress/zstd"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// A real worker in another process with no durable local files. Credentials
// travel only over the test's private pipe, never in arguments or output.
func TestTraceWorkerSubprocess(t *testing.T) {
	if os.Getenv("LOOP_TEST_WORKER_CHILD") != "trace" {
		t.Skip("subprocess helper")
	}
	var cfg Config
	if err := json.NewDecoder(os.Stdin).Decode(&cfg); err != nil {
		t.Fatal("missing fixture")
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal("worker failed to start")
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err = s.Shutdown(ctx); err != nil {
		t.Fatal("worker drain failed")
	}
}
func startTraceProcess(t *testing.T, cfg Config) *os.Process {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestTraceWorkerSubprocess$")
	cmd.Env = []string{"LOOP_TEST_WORKER_CHILD=trace", "GOMAXPROCS=2"}
	pipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pipe.Close()
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("worker did not drain")
		}
	})
	if err = json.NewEncoder(pipe).Encode(cfg); err != nil {
		t.Fatal("cannot send worker fixture")
	}
	return cmd.Process
}

// Optional end-to-end recovery test. It intentionally waits out the actual
// Redis upload lease instead of editing any scheduler key or faking time.
func TestTraceProcessRecovery(t *testing.T) {
	if os.Getenv("LOOP_TEST_TRACE_PROCESS") != "1" {
		t.Skip("set LOOP_TEST_TRACE_PROCESS=1 to exercise a real process kill and lease expiry")
	}
	s, _ := traceFixture(t)
	op := "restart-" + newID()
	root := traceRoot("", "u", op)
	archive, storage := localTraceStorage(t, root)
	upstream, err := url.Parse(storage.Endpoint)
	if err != nil {
		t.Fatal("test endpoint")
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	uploaded := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	proxy.ModifyResponse = func(r *http.Response) error {
		if r.Request.Method == http.MethodPut && r.StatusCode == http.StatusOK && strings.HasSuffix(r.Request.URL.Path, "/snapshot.json.zst") {
			close(uploaded)
			<-release
		}
		return nil
	}
	endpoint := httptest.NewServer(proxy)
	defer endpoint.Close()
	defer unblock()
	cfg := s.cfg
	cfg.ServiceToken, cfg.GatewayToken = newID(), newID()
	cfg.HostURL, cfg.AdapterURL, cfg.GatewayURL = "http://127.0.0.1:1", "http://127.0.0.1:1", "http://127.0.0.1:1"
	cfg.TraceS3 = storage
	cfg.TraceS3.Endpoint = endpoint.URL
	stageTraceFixture(t, s, op, 3)
	first := startTraceProcess(t, cfg)
	select {
	case <-uploaded:
	case <-time.After(18 * time.Second):
		t.Fatal("worker failed to reach the blocked compatibility PUT")
	}
	if err = first.Kill(); err != nil {
		t.Fatal("worker process kill failed")
	}
	unblock()
	ctx := t.Context()
	d := s.diagnostics
	keys := d.keys(op)
	if s.store.db.LLen(ctx, keys[1]).Val() != 3 || s.store.db.HExists(ctx, keys[0], "published").Val() {
		t.Fatal("upload acknowledgement was not fenced")
	}
	firstSnapshot, err := archive.Get(ctx, root+"snapshot.json.zst")
	if err != nil {
		t.Fatal("PUT did not reach object storage", err)
	}
	signals := connect.NewRequest(&v1.TraceSignals{OperationId: op, Epoch: 1, Seq: 3, EventId: "late", ResultJson: []byte(`[{"type":"loop.signal.unknown","timestamp":10,"data":{}}]`)})
	if _, err = d.AttachSignals(ctx, signals); err != nil {
		t.Fatal("lost late signal", err)
	}
	cfg.TraceS3 = storage
	start := time.Now()
	startTraceProcess(t, cfg)
	var final *v1.TracePublication
	for deadline := time.Now().Add(traceLease + 20*time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		rows, err := d.current(ctx, []string{op})
		if err != nil {
			t.Fatal(err)
		}
		if row := rows[op]; row != nil && row.Revision == 2 && row.State == "ready" {
			final = row
			break
		}
	}
	if final == nil || final.CoveredSeq != 3 || s.store.db.LLen(ctx, keys[1]).Val() != 0 || s.store.db.HGet(ctx, keys[2], "bytes").Val() != "0" {
		t.Fatal("new worker failed to recover immutable revision or signal")
	}
	if final.ExportKey != root+"snapshot-2.json.zst" {
		t.Fatal("wrong sealed snapshot")
	}
	history, err := d.Lookup(ctx, connect.NewRequest(&v1.TraceLookup{Feed: true, Limit: 10}))
	if err != nil || len(history.Msg.Items) != 2 || history.Msg.Items[0].Revision != 1 || history.Msg.Items[1].Revision != 2 {
		t.Fatal("unexpected recovery feed")
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	for i, key := range []string{root + "snapshot.json.zst", final.ExportKey} {
		compressed, err := archive.Get(ctx, key)
		if err != nil || i == 0 && fingerprint(compressed) != fingerprint(firstSnapshot) {
			t.Fatal("first snapshot was overwritten")
		}
		body, err := dec.DecodeAll(compressed, nil)
		if err != nil || strings.Count(string(body), "loop.signal.unknown") != i {
			t.Fatal("late signal missing or attached twice")
		}
	}
	t.Logf("real worker kill after snapshot PUT, lease=%v recovery=%v revisions=2 steps=3 pendingBytes=0", traceLease, time.Since(start))
	if _, err = d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op})); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(12 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if s.store.db.HExists(ctx, keys[0], "recheckAt").Val() {
			if _, err = archive.Get(ctx, final.ExportKey); err == nil {
				t.Fatal("revoked snapshot still present")
			}
			return
		}
	}
	t.Fatal("source deletion did not purge the prefix")
}
