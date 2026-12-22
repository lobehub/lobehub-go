package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lobehub/lobehub-go/internal/testredis"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"

	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
)

type processSample struct {
	WorkerFD, WorkerGoroutines, Active               int
	WorkerHeapBytes                                  uint64
	RedisFD                                          int `json:"redis_connections"`
	RedisIdle                                        int `json:"redis_idle_connections"`
	Jobs                                             int `json:"journal_jobs"`
	Retries                                          int `json:"retries_total"`
	Rejected                                         int `json:"journal_rejected_total"`
	HostActive, HostIdle, AdapterActive, AdapterIdle int
	HostNew, AdapterNew                              int
	Acquires, Models, Commits                        int32
}

// Count each actual Redis socket independently of the HTTP reuse window.
// At concurrency four there can be at most eight ordinary connections and
// one Pub/Sub listener. No connected window or device owns a Redis socket.
func (s processSample) appFD(t *testing.T) int {
	t.Helper()
	if s.RedisFD < 1 || s.RedisFD > 9 || s.RedisIdle < 0 || s.RedisIdle > 4 || s.RedisIdle > s.RedisFD {
		t.Fatal("Redis connection pool exceeded its budget", s)
	}
	return s.WorkerFD - s.RedisFD
}

func (s processSample) pooled() int {
	return s.HostIdle + s.HostNew + s.AdapterIdle + s.AdapterNew
}

func workerProcess(t *testing.T, url, token, endpoint, deployment string) func(string) processSample {
	h := newLoadHost(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(life, exe, "-test.run=^TestGatewayLoadWorker$")
	cmd.Env = []string{"LOOP_LOAD_CHILD=1", "GOMAXPROCS=2"}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		in.Close()
		// A failed heartbeat or dial can strand an active synthetic model
		// waiting for "end". Do not leave its Worker waiting for the test timeout.
		if t.Failed() {
			cancel()
		}
		stop := time.AfterFunc(5*time.Second, cancel)
		defer stop.Stop()
		if err := cmd.Wait(); err != nil && !t.Failed() {
			t.Error("worker exit", err)
		}
	})
	encoder, decoder := json.NewEncoder(in), json.NewDecoder(out)
	if err := encoder.Encode(map[string]any{"CheckpointRedisURL": endpoint, "DeploymentID": deployment, "GatewayURL": url, "GatewayToken": token, "ServiceToken": h.token, "HostURL": h.host.url, "AdapterURL": h.adapter.url, "MetricsToken": rand.Text() + rand.Text(), "Concurrency": 4}); err != nil {
		t.Fatal(err)
	}
	var address string
	if err := decoder.Decode(&address); err != nil {
		t.Fatal(err)
	}
	// Keep the driver's own four admission requests out of the measured pools.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	t.Cleanup(client.CloseIdleConnections)
	dispatch := rpc.NewDispatchServiceClient(client, address)
	return func(action string) processSample {
		t.Helper()
		switch action {
		case "start":
			h.start(t, dispatch)
		case "end":
			for range 4 {
				h.finish <- struct{}{}
			}
		case "sample":
		default:
			t.Fatal(action)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if err := encoder.Encode("sample"); err != nil {
				t.Fatal(err)
			}
			var sample processSample
			if err := decoder.Decode(&sample); err != nil {
				t.Fatal(err)
			}
			sample.HostActive, sample.HostIdle, sample.HostNew = h.host.count()
			sample.AdapterActive, sample.AdapterIdle, sample.AdapterNew = h.adapter.count()
			sample.Acquires, sample.Models, sample.Commits = h.acquired.Load(), h.models.Load(), h.committed.Load()
			if action != "end" || (sample.Active == 0 && sample.Jobs == 0 && sample.HostActive == 0 && sample.AdapterActive == 0) {
				return sample
			}
			if time.Now().After(deadline) {
				t.Fatal("work did not drain", sample)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func parallelLoad(t *testing.T, from, to int, f func(int) error) {
	t.Helper()
	var wg sync.WaitGroup
	failures := make(chan error, 1)
	for lane := range 48 {
		wg.Go(func() {
			for i := from + lane; i < to; i += 48 {
				if len(failures) != 0 {
					return
				}
				if err := f(i); err != nil {
					select {
					case failures <- fmt.Errorf("client %d: %w", i, err):
					default:
					}
					return
				}
			}
		})
	}
	wg.Wait()
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}
}

func clientPair(ctx context.Context, cfg Config, windowURL, deviceURL string, n int) ([2]*websocket.Conn, error) {
	var pair [2]*websocket.Conn
	id := "idle-" + strconv.Itoa(n)
	for role, base := range []string{windowURL, deviceURL} {
		claims := validClaims(id)
		var data jwt.Claims = claims
		if role == 1 {
			claims.Audience = jwt.ClaimStrings{ticketIssuer + ":device"}
			data = struct {
				jwt.RegisteredClaims
				Device string `json:"deviceId"`
			}{claims, "test"}
		}
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, data).SignedString([]byte(cfg.JWTSecret))
		if err != nil {
			return pair, err
		}
		path := browserPath + "?clientId=test&token=" + token
		expected := "ready"
		if role == 1 {
			path = "/ws?engine=go-v1&userId=" + id + "&deviceId=test"
			expected = "auth_success"
		}
		ws, _, err := websocket.Dial(ctx, base+path, nil)
		if err != nil {
			var failure *net.OpError
			if errors.As(err, &failure) {
				return pair, failure
			}
			return pair, errors.New("load socket handshake failed")
		}
		pair[role] = ws
		if role == 1 {
			if err := wsjson.Write(ctx, ws, map[string]string{"type": "auth", "tokenType": "jwt", "token": token}); err != nil {
				return pair, err
			}
		}
		var reason struct{ Type string }
		if err := wsjson.Read(ctx, ws, &reason); err != nil || reason.Type != expected {
			return pair, errors.New("load client authentication failed")
		}
	}
	return pair, nil
}

// Each mode is opt-in. Thousands of loopback sockets require an isolated
// Linux network namespace even when the driver runs on another OS.
func loadCount(t *testing.T, mode string) int {
	t.Helper()
	selected := os.Getenv("LOOP_GATEWAY_LOAD_MODE")
	if selected == "" {
		selected = "idle"
	}
	if selected != mode || os.Getenv("LOOP_GATEWAY_LOAD") == "" {
		t.Skipf("run scripts/gateway-load.sh %s", mode)
	}
	if runtime.GOOS != "linux" || os.Getenv("LOOP_LOAD_ISOLATED") != "1" {
		t.Fatal("use scripts/gateway-load.sh in an isolated Linux container")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range interfaces {
		if i.Flags&net.FlagUp != 0 && i.Flags&net.FlagLoopback == 0 {
			t.Fatal("load test requires a network namespace with only loopback enabled")
		}
	}
	count, err := strconv.Atoi(os.Getenv("LOOP_GATEWAY_LOAD"))
	if err != nil || count < 1 || count > 10000 {
		t.Fatal("LOOP_GATEWAY_LOAD must be between 1 and 10000")
	}
	return count
}

type loadHarness struct {
	gw        *Server
	step      func(string) processSample
	clients   [][2]*websocket.Conn
	listeners [][2]string
}

func newLoadHarness(t *testing.T, count, listeners int) *loadHarness {
	t.Helper()
	cfg := Config{ServiceToken: rand.Text() + rand.Text(), JWTSecret: rand.Text() + rand.Text(), CheckpointRedisURL: testredis.URL(t), DeploymentID: rand.Text(), ReceiptToken: rand.Text() + rand.Text(), HostURL: "http://127.0.0.1:1"}
	gw, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h := &loadHarness{gw: gw, clients: make([][2]*websocket.Conn, count)}
	for range listeners {
		windows, devices := httptest.NewServer(gw), httptest.NewServer(gw)
		t.Cleanup(windows.Close)
		t.Cleanup(devices.Close)
		h.listeners = append(h.listeners, [2]string{windows.URL, devices.URL})
	}
	t.Cleanup(func() {
		if err := gw.Close(); err != nil {
			t.Error(err)
		}
	})
	h.step = workerProcess(t, h.listeners[0][0], cfg.ServiceToken, cfg.CheckpointRedisURL, cfg.DeploymentID)
	t.Cleanup(func() { h.disconnect(t) })
	return h
}

func closeLoadPair(pair [2]*websocket.Conn) {
	for _, ws := range pair {
		if ws != nil {
			_ = ws.CloseNow()
		}
	}
}

func (h *loadHarness) disconnect(t *testing.T) {
	parallelLoad(t, 0, len(h.clients), func(i int) error {
		closeLoadPair(h.clients[i])
		h.clients[i] = [2]*websocket.Conn{}
		return nil
	})
}

func (h *loadHarness) connect(t *testing.T, from, to, round int, subscribe bool) {
	t.Helper()
	endpoint := h.listeners[round%len(h.listeners)]
	parallelLoad(t, from, to, func(i int) error {
		ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
		defer stop()
		// Alternate abrupt disconnect and takeover before closing the prior
		// pair. Keep the prior pair reachable by cleanup if the dial fails.
		old := h.clients[i]
		if (i+round)%2 == 0 {
			closeLoadPair(old)
			old = [2]*websocket.Conn{}
			h.clients[i] = old
		}
		pair, err := clientPair(ctx, h.gw.cfg, endpoint[0], endpoint[1], i)
		if err != nil {
			closeLoadPair(pair)
			return err
		}
		h.clients[i] = pair
		closeLoadPair(old)
		if !subscribe {
			return nil
		}
		req := request{Type: "subscribe", OperationID: fmt.Sprintf("op_go_idle_%d", i)}
		if err := wsjson.Write(ctx, pair[0], req); err != nil {
			return err
		}
		var reply struct {
			Type        string
			OperationID string
			Pending     bool
		}
		if err := wsjson.Read(ctx, pair[0], &reply); err != nil || reply.Type != "resume_complete" || !reply.Pending || reply.OperationID != req.OperationID {
			return errors.New("idle subscription not restored")
		}
		return nil
	})
}

func (h *loadHarness) heartbeat(t *testing.T, from, to int) {
	t.Helper()
	parallelLoad(t, from, to, func(i int) error {
		ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
		defer stop()
		for _, ws := range h.clients[i] {
			if err := ws.Write(ctx, websocket.MessageText, []byte(`{"type":"heartbeat"}`)); err != nil {
				return err
			}
			var ack struct{ Type string }
			if err := wsjson.Read(ctx, ws, &ack); err != nil || ack.Type != "heartbeat_ack" {
				return errors.New("heartbeat failed")
			}
		}
		return nil
	})
}

func TestGatewayIdleScale(t *testing.T) {
	maxCount := loadCount(t, "idle")
	t.Run("bridge", profileGatewayTransport)
	cycle := 30 * time.Second
	if raw := os.Getenv("LOOP_GATEWAY_LOAD_CYCLE"); raw != "" {
		var err error
		cycle, err = time.ParseDuration(raw)
		if err != nil || cycle <= 0 || cycle > 35*time.Second {
			t.Fatal("invalid heartbeat interval")
		}
	}
	h := newLoadHarness(t, maxCount, 1)
	gw, step := h.gw, h.step
	var baseline processSample
	var completed int32
	prior := 0
	levels := []int{0}
	if maxCount > 1000 {
		levels = append(levels, 1000)
	}
	levels = append(levels, maxCount)
	for _, count := range levels {
		began := time.Now()
		h.connect(t, prior, count, 0, false)
		prior = count
		t.Logf("connected %d pairs in %s", count, time.Since(began).Round(time.Millisecond))
		heartbeat := func() {
			if count == 0 {
				return
			}
			select {
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			case <-time.After(cycle):
			}
			h.heartbeat(t, 0, count)
		}
		for range 2 {
			heartbeat()
		}
		idle := step("sample")
		if idle.Acquires != completed || idle.Commits != completed || idle.Models != completed {
			t.Fatal("idle connected clients started execution", idle)
		}
		active := step("start")
		heartbeat()
		busy := step("sample")
		if gw.stats()["active_publish_streams"] != 4 || active.Active != 4 || busy.Active != 4 || busy.AdapterActive != 4 || busy.Jobs != 4 {
			t.Fatal("wrong active stream budget")
		}
		step("end")
		completed += 4
		deadline := time.Now().Add(5 * time.Second)
		for gw.stats()["active_publish_streams"] != 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		released := step("sample")
		stats := gw.stats()
		if stats["connections"] != uint64(count) || stats["devices"] != uint64(count) {
			t.Fatal(stats)
		}
		for _, key := range strings.Fields("subscriptions device_pending active_publish_streams active_rpc bridges publishers") {
			if stats[key] != 0 {
				t.Fatalf("leaked %s: %d", key, stats[key])
			}
		}
		if released.Commits != completed || released.Models != completed || released.Acquires != completed {
			t.Fatal("inconsistent execution count", released)
		}
		if count == 0 {
			baseline = idle
		} else if cycle >= 30*time.Second && idle.pooled() != 0 {
			t.Fatal("pool did not expire over two heartbeat cycles", idle)
		}
		for _, sample := range []processSample{idle, released} {
			// Idle HTTP sockets are deliberately reusable. Account for each
			// observed socket and its read/write loops, then compare to cold.
			n := sample.pooled()
			if n > 8 || sample.appFD(t) > baseline.appFD(t)+n+1 || sample.WorkerGoroutines > baseline.WorkerGoroutines+2*n+2 || sample.Active != 0 || sample.Jobs != 0 || sample.Retries != 0 || sample.Rejected != 0 || sample.HostActive != 0 || sample.AdapterActive != 0 {
				t.Fatal("Worker resources increased", sample, baseline)
			}
		}
		raw, _ := json.Marshal(map[string]any{"windows": count, "devices": count, "heartbeat": cycle.String(), "idle": idle, "active": busy, "released": released, "gateway": stats})
		t.Log(string(raw))
	}
	if cycle >= 30*time.Second {
		start := time.Now()
		for {
			last := step("sample")
			if last.pooled() == 0 && last.appFD(t) <= baseline.appFD(t) && last.WorkerGoroutines <= baseline.WorkerGoroutines {
				t.Logf("peer observed all worker HTTP pools closed after %s, cold=%+v released=%+v", time.Since(start).Round(time.Millisecond), baseline, last)
				break
			}
			if time.Since(start) > 35*time.Second {
				t.Fatal("shared Worker transport not reclaimed", last)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
}
