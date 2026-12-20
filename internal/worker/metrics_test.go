package worker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

func scrape(s *Service, token, origin string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", "/internal/v1/metrics", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}

func TestMetricsPrivateReadOnly(t *testing.T) {
	_, cfg, _ := fixture(t)
	for _, token := range []string{"short", cfg.GatewayToken, cfg.ServiceToken, " " + strings.Repeat("x", 32)} {
		cfg.MetricsToken = token
		if s, err := New(cfg); err == nil {
			_ = s.Shutdown(t.Context())
			t.Fatal("accepted shared or weak token")
		}
	}
	cfg.MetricsToken = ""
	disabled, _ := start(t, cfg)
	if scrape(disabled, "", "").Code != http.StatusNotFound {
		t.Fatal("metrics enabled by default")
	}
	cfg.Path += "-metrics"
	cfg.MetricsToken = strings.Repeat("m", 32)
	s, _ := start(t, cfg)
	for _, token := range []string{"", cfg.ServiceToken, cfg.GatewayToken} {
		if scrape(s, token, "").Code != http.StatusUnauthorized {
			t.Fatal("metrics authorization bypassed")
		}
	}
	if scrape(s, cfg.MetricsToken, "https://example.com").Code != http.StatusUnauthorized {
		t.Fatal("browser request accepted")
	}
	req := httptest.NewRequest("POST", "/lobehub.loop.v1.DispatchService/Wake", nil)
	req.Header.Set("Authorization", "Bearer "+cfg.MetricsToken)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatal("scrape token granted dispatch")
	}
	w := scrape(s, cfg.MetricsToken, "")
	if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Body.String(), "loop_worker_ready 1\n") {
		t.Fatal("missing authenticated readiness")
	}
	s.Drain()
	if !strings.Contains(scrape(s, cfg.MetricsToken, "").Body.String(), "loop_worker_ready 0\n") {
		t.Fatal("missing drain state")
	}
}

func TestMetricsConsistentHistograms(t *testing.T) {
	tr := localJournal(t)
	tr.cfg.MetricsToken = "only-for-scraping"
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 125 {
				tr.observe(mFirstToken, 5*time.Millisecond)
				tr.observe(mFirstToken, -time.Second)
			}
		})
	}
	for range 3 {
		scrape(tr.Service, tr.cfg.MetricsToken, "")
	}
	wg.Wait()
	text := scrape(tr.Service, tr.cfg.MetricsToken, "").Body.String()
	for _, line := range []string{
		`loop_worker_phase_seconds_bucket{phase="model.first_token",le="0.002"} 0`,
		`loop_worker_phase_seconds_bucket{phase="model.first_token",le="0.005"} 1000`,
		`loop_worker_phase_seconds_bucket{phase="model.first_token",le="+Inf"} 1000`,
		`loop_worker_phase_seconds_count{phase="model.first_token"} 1000`,
		`loop_worker_phase_seconds_count{phase="model.first_visible"} 0`,
		"loop_worker_gc_pause_seconds_count ",
		"loop_worker_scheduler_seconds_count ",
	} {
		if !strings.Contains(text, line) {
			t.Errorf("missing %q", line)
		}
	}
	if strings.Contains(text, tr.cfg.MetricsToken) || strings.Contains(text, tr.j.ClaimID) || strings.Contains(text, tr.store.workerID) {
		t.Fatal("leaked secret or identifier")
	}
}

func TestMetricsTrackDurableAcknowledgements(t *testing.T) {
	tr := localJournal(t)
	tr.cfg.MetricsToken = "only-for-scraping"
	traceSteps(t, tr, 1, 6)
	queueSeal(t, tr)
	if q, err := tr.queueSnapshot(); err != nil || q.bytes == 0 || q.jobs != 1 {
		t.Fatal(q, err)
	}
	tr.traces = archiveStub{append: func(b *v1.TraceBatch) error { return errShort }}
	if !tr.shipOne(t.Context()) || tr.metrics.acknowledgedSteps.Load() != 0 {
		t.Fatal("unconfirmed steps counted")
	}
	retryNow(t, tr)
	tr.traces = archiveStub{append: func(*v1.TraceBatch) error { return nil }, seal: func(*v1.TraceSeal) {}}
	drainArchive(t, tr)
	text := scrape(tr.Service, tr.cfg.MetricsToken, "").Body.String()
	for _, line := range []string{
		"loop_worker_trace_backlog_bytes 0",
		"loop_worker_trace_lost_records_total 0",
		"loop_worker_trace_delivery_errors_total 1",
		"loop_worker_trace_acknowledged_steps_total 6",
		"loop_worker_trace_seal_ready_total 1",
		`loop_worker_phase_seconds_count{phase="trace.append"} 2`,
		`loop_worker_phase_seconds_count{phase="trace.seal"} 1`,
	} {
		if !strings.Contains(text, line+"\n") {
			t.Errorf("missing %q", line)
		}
	}
}
