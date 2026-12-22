package worker

import (
	"crypto/subtle"
	"encoding/binary"
	"fmt"
	"math"
	"net/http"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

// All names are static. Neither adapter error strings nor identifiers from a
// request may enter this surface. Histograms are scoped to a worker process.
type phaseID uint8

const (
	mWake phaseID = iota
	mQueue
	mAcquire
	mRestore
	mGateway
	mCompile
	mDispatch
	mFirstToken
	mFirstVisible
	mModelTail
	mModelTotal
	mCheckpoint
	mCapture
	mSync
	mTool
	mPark
	mCommit
	mNotify
	mAppend
	mSeal
	mConfirm
	mCount
)

var phaseNames = [mCount]string{
	mWake: "wake.persist", mQueue: "ready.claim", mAcquire: "host.acquire", mRestore: "restore",
	mGateway: "gateway.open", mCompile: "context.compile", mDispatch: "model.dispatch",
	mFirstToken: "model.first_token", mFirstVisible: "model.first_visible", mModelTail: "model.tail",
	mModelTotal: "model.total", mCheckpoint: "checkpoint", mCapture: "trace.capture", mSync: "host.sync",
	mTool: "tool.batch", mPark: "host.park", mCommit: "host.commit", mNotify: "gateway.terminal",
	mAppend: "trace.append", mSeal: "trace.seal", mConfirm: "trace.confirm",
}
var bounds = [...]time.Duration{
	50 * time.Microsecond, 100 * time.Microsecond, 250 * time.Microsecond, 500 * time.Microsecond,
	time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond,
	50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second,
	5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 5 * time.Minute, 30 * time.Minute, 2 * time.Hour,
}

type durationMetric struct {
	mu      sync.Mutex
	bins    [len(bounds) + 1]uint64
	seconds float64
}

type workerMetrics struct {
	usage                                                                                                                   usageMetrics
	phases                                                                                                                  [mCount]durationMetric
	retries, rejected, modelRetries, capturedBytes, acknowledgedSteps, uploadErrors, sealReady, sealPending, sealIncomplete atomic.Uint64
}

func (s *Service) observe(id phaseID, d time.Duration) {
	if s == nil || d < 0 {
		return
	}
	i := 0
	for i < len(bounds) && d > bounds[i] {
		i++
	}
	h := &s.metrics.phases[id]
	h.mu.Lock()
	h.bins[i]++
	h.seconds += d.Seconds()
	h.mu.Unlock()
}

func (s *Service) elapsed(id phaseID, start time.Time) {
	s.observe(id, time.Since(start))
}

func (m *workerMetrics) writePhases(b *strings.Builder) {
	const name = "loop_worker_phase_seconds"
	fmt.Fprintf(b, "# HELP %s Elapsed seconds by phase. Nested phases overlap.\n# TYPE %s histogram\n", name, name)
	for id, label := range phaseNames {
		h := &m.phases[id]
		h.mu.Lock()
		bins, sum := h.bins, h.seconds
		h.mu.Unlock()
		var n uint64
		for i, limit := range bounds {
			n += bins[i]
			fmt.Fprintf(b, "%s_bucket{phase=%q,le=\"%g\"} %d\n", name, label, limit.Seconds(), n)
		}
		n += bins[len(bounds)]
		fmt.Fprintf(b, "%s_bucket{phase=%q,le=\"+Inf\"} %d\n%s_sum{phase=%q} %g\n%s_count{phase=%q} %d\n", name, label, n, name, label, sum, name, label, n)
	}
}

type deliveryCounters struct {
	jobs, rejected, bytes, lost uint64
	overdue                     float64
}

// Scrapes read constant-size counters and the first deadline only. The
// database transaction ends before any formatting or network I/O.
func (s *Service) queueSnapshot() (q deliveryCounters, err error) {
	err = s.store.db.View(func(tx *bolt.Tx) error {
		q.jobs = tx.Bucket(jobs).Sequence()
		q.rejected = tx.Bucket(rejected).Sequence()
		q.bytes = tx.Bucket(tracePending).Sequence() + tx.Bucket(traceDue).Sequence()
		q.lost = tx.Bucket(traceLoss).Sequence()
		if key, _ := tx.Bucket(traceReady).Cursor().First(); len(key) >= 8 {
			q.overdue = max(0, time.Since(time.UnixMilli(int64(binary.BigEndian.Uint64(key)))).Seconds())
		}
		return nil
	})
	return
}

func (s *Service) serveMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Origin") != "" || s.cfg.MetricsToken == "" || subtle.ConstantTimeCompare([]byte("Bearer "+s.cfg.MetricsToken), []byte(r.Header.Get("Authorization"))) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	q, err := s.queueSnapshot()
	if err != nil {
		http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
		return
	}
	var b strings.Builder
	scalar := func(name, kind string, value any) {
		fmt.Fprintf(&b, "# TYPE loop_worker_%s %s\nloop_worker_%s %v\n", name, kind, name, value)
	}
	ready := 0
	if s.ready.Load() {
		ready = 1
	}
	scalar("ready", "gauge", ready)
	if c := s.shared; c != nil {
		scalar("snapshot_peer_request_total", "counter", c.peers.requested.Load())
		scalar("snapshot_peer_served_total", "counter", c.peers.served.Load())
		scalar("snapshot_peer_miss_total", "counter", c.peers.missed.Load())
		scalar("checkpoint_adopt_total", "counter", c.adopted.Load())
		scalar("checkpoint_repair_total", "counter", c.repaired.Load())
		scalar("snapshot_saved_total", "counter", c.snapshotsSaved.Load())
		scalar("snapshot_dropped_total", "counter", c.snapshotsDropped.Load())
		scalar("snapshot_recovered_total", "counter", c.snapshotsLoaded.Load())
		scalar("snapshot_miss_total", "counter", c.snapshotMisses.Load())
		scalar("trace_fallback_gap_total", "counter", c.missedBackups.Load())
		scalar("trace_fallback_recovered_total", "counter", c.recoveredBackups.Load())
		scalar("draft_queue", "gauge", len(c.drafts))
		scalar("draft_dropped_total", "counter", c.dropped.Load())
	}
	scalar("active", "gauge", s.active.Load())
	scalar("concurrency", "gauge", s.cfg.Concurrency)
	scalar("journal_jobs", "gauge", q.jobs)
	scalar("journal_rejected_total", "counter", q.rejected)
	scalar("retries_total", "counter", s.metrics.retries.Load())
	scalar("wake_rejected_total", "counter", s.metrics.rejected.Load())
	scalar("model_retries_total", "counter", s.metrics.modelRetries.Load())
	scalar("trace_backlog_bytes", "gauge", q.bytes)
	scalar("trace_capacity_bytes", "gauge", traceLimit)
	scalar("trace_overdue_seconds", "gauge", q.overdue)
	scalar("trace_lost_records_total", "counter", q.lost)
	scalar("trace_capture_bytes_total", "counter", s.metrics.capturedBytes.Load())
	scalar("trace_acknowledged_steps_total", "counter", s.metrics.acknowledgedSteps.Load())
	scalar("trace_delivery_errors_total", "counter", s.metrics.uploadErrors.Load())
	scalar("trace_seal_ready_total", "counter", s.metrics.sealReady.Load())
	scalar("trace_seal_pending_total", "counter", s.metrics.sealPending.Load())
	scalar("trace_seal_incomplete_total", "counter", s.metrics.sealIncomplete.Load())
	s.metrics.writePhases(&b)
	s.metrics.usage.write(&b)
	writeRuntime(&b)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}

// Go exposes the runtime distributions as counts with exclusive upper bounds.
// A sum cannot be reconstructed from these counts, so omit it.
func writeRuntime(b *strings.Builder) {
	samples := []metrics.Sample{{Name: "/sched/latencies:seconds"}, {Name: "/sched/pauses/total/gc:seconds"}}
	metrics.Read(samples)
	for i, name := range []string{"loop_worker_scheduler_seconds", "loop_worker_gc_pause_seconds"} {
		if samples[i].Value.Kind() != metrics.KindFloat64Histogram {
			continue
		}
		h := samples[i].Value.Float64Histogram()
		fmt.Fprintf(b, "# TYPE %s histogram\n", name)
		var n uint64
		for j, c := range h.Counts {
			n += c
			upper := h.Buckets[j+1]
			if math.IsInf(upper, 1) {
				break
			}
			if upper <= 0 {
				continue
			}
			// Bucket endpoints are exclusive. Report the previous representable
			// value so Prometheus's inclusive bound covers exactly this range.
			fmt.Fprintf(b, "%s_bucket{le=\"%g\"} %d\n", name, math.Nextafter(upper, 0), n)
		}
		fmt.Fprintf(b, "%s_bucket{le=\"+Inf\"} %d\n%s_count %d\n", name, n, name, n)
	}
}
