package gateway_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lobehub/lobehub-go/internal/worker"
)

// The child contains the real Worker, its listener, journal, queue and
// metrics. No browser, device, host or model fixture runs in this process.
func TestGatewayLoadWorker(t *testing.T) {
	if os.Getenv("LOOP_LOAD_CHILD") != "1" {
		t.Skip("isolated Worker subprocess")
	}
	input, output := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var cfg worker.Config
	if err := input.Decode(&cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Path = filepath.Join(t.TempDir(), "journal.db")
	svc, err := worker.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(svc.Handler())
	defer func() {
		server.Close()
		ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := svc.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := output.Encode(server.URL); err != nil {
		t.Fatal(err)
	}
	for {
		var action string
		if err := input.Decode(&action); err == io.EOF {
			return
		} else if err != nil || action != "sample" {
			t.Fatal(err, action)
		}
		req := httptest.NewRequest(http.MethodGet, "/internal/v1/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+cfg.MetricsToken)
		res := httptest.NewRecorder()
		server.Config.Handler.ServeHTTP(res, req)
		if res.Code != 200 {
			t.Fatal(res.Code)
		}
		metrics := map[string]uint64{}
		for _, line := range strings.Split(res.Body.String(), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				continue
			}
			if v, e := strconv.ParseUint(fields[1], 10, 64); e == nil {
				metrics[fields[0]] = v
			}
		}
		sample := map[string]uint64{}
		for _, name := range []string{"active", "journal_jobs", "retries_total", "journal_rejected_total"} {
			v, ok := metrics["loop_worker_"+name]
			if !ok {
				t.Fatal("missing metric", name)
			}
			sample[name] = v
		}
		runtime.GC()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		fd, err := os.Open("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		names, err := fd.Readdirnames(-1)
		fd.Close()
		if err != nil {
			t.Fatal(err)
		}
		sample["WorkerFD"] = uint64(len(names) - 1)
		sample["WorkerGoroutines"] = uint64(runtime.NumGoroutine())
		sample["WorkerHeapBytes"] = mem.HeapAlloc
		if err := output.Encode(sample); err != nil {
			t.Fatal(err)
		}
	}
}
