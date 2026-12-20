package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"
)

type loadStep struct {
	URL, Token, Action string
}
type processSample struct {
	WorkerFD, WorkerGoroutines, WorkerStreams int
	WorkerHeapBytes                           uint64
}

func reportWorker(n int) processSample {
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	fdCount := -1
	for _, path := range []string{"/proc/self/fd", "/dev/fd"} {
		fd, err := os.Open(path)
		if err != nil {
			continue
		}
		names, err := fd.Readdirnames(-1)
		fd.Close()
		if err == nil {
			fdCount = len(names) - 1
			break
		}
	}
	return processSample{fdCount, runtime.NumGoroutine(), n, mem.HeapAlloc}
}

// This child executes only the actual Worker-side gateway client. The driver,
// idle users, device simulators, and HTTP listeners all live in the parent.
func TestGatewayLoadWorker(t *testing.T) {
	if os.Getenv("LOOP_LOAD_CHILD") != "1" {
		t.Skip("private load-test subprocess")
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var publishers []*Publisher
	for {
		var step loadStep
		if err := in.Decode(&step); err == io.EOF {
			return
		} else if err != nil {
			t.Fatal(err)
		}
		switch step.Action {
		case "start":
			for range 4 {
				p, err := Open(t.Context(), step.URL, step.Token, Init{OperationID: rand.Text(), StreamID: rand.Text(), Epoch: 1, UserID: "active"})
				if err != nil {
					t.Fatal(err)
				}
				publishers = append(publishers, p)
			}
		case "batch":
			for i := range 25 {
				for _, p := range publishers {
					if err := p.Publish(t.Context(), fmt.Sprintf("e%d", i), json.RawMessage(`{"type":"stream_chunk","data":{"content":"batch"}}`)); err != nil {
						t.Fatal(err)
					}
				}
			}
		case "end":
			for _, p := range publishers {
				if err := p.End(t.Context(), "done", json.RawMessage(done)); err != nil {
					t.Fatal(err)
				}
				p.Close()
			}
			publishers = nil
		case "sample":
		default:
			t.Fatal("unknown load step")
		}
		if err := out.Encode(reportWorker(len(publishers))); err != nil {
			t.Fatal(err)
		}
	}
}

func workerProcess(t *testing.T, url, token string) func(string) processSample {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestGatewayLoadWorker$")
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
	t.Cleanup(func() { in.Close(); _ = cmd.Wait() })
	encoder, decoder := json.NewEncoder(in), json.NewDecoder(out)
	return func(action string) processSample {
		if err := encoder.Encode(loadStep{url, token, action}); err != nil {
			t.Fatal(err)
		}
		var sample processSample
		if err := decoder.Decode(&sample); err != nil {
			t.Fatal(err)
		}
		return sample
	}
}

func parallelLoad(t *testing.T, from, to int, f func(int) error) {
	t.Helper()
	var wg sync.WaitGroup
	failures := make(chan error, 1)
	for lane := range 48 {
		wg.Go(func() {
			for i := from + lane; i < to; i += 48 {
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

// Opt in explicitly. The test opens real loopback sockets and never changes
// host limits. Use separate listeners for the two ingress roles.
func TestGatewayIdleScale(t *testing.T) {
	maxCount, err := strconv.Atoi(os.Getenv("LOOP_GATEWAY_LOAD"))
	if err != nil || maxCount < 1 {
		t.Skip("set LOOP_GATEWAY_LOAD to a positive window/device count")
	}
	if maxCount > 1000 && os.Getenv("LOOP_LOAD_ISOLATED") != "1" {
		t.Fatal("use scripts/gateway-load.sh for high connection counts")
	}
	if maxCount > 10000 {
		t.Fatal("test limited to 10,000 windows and devices")
	}
	t.Run("bridge", profileGatewayTransport)
	cycle := 30 * time.Second
	if raw := os.Getenv("LOOP_GATEWAY_LOAD_CYCLE"); raw != "" {
		cycle, err = time.ParseDuration(raw)
		if err != nil || cycle <= 0 || cycle > 35*time.Second {
			t.Fatal("invalid heartbeat interval")
		}
	}
	cfg := Config{ServiceToken: rand.Text() + rand.Text(), JWTSecret: rand.Text() + rand.Text(), DeviceJournal: filepath.Join(t.TempDir(), "devices.db"), ReceiptToken: rand.Text() + rand.Text(), HostURL: "http://127.0.0.1:1"}
	gw, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	windows, devices := httptest.NewServer(gw), httptest.NewServer(gw)
	defer windows.Close()
	defer devices.Close()
	defer gw.Close()
	step := workerProcess(t, windows.URL, cfg.ServiceToken)
	clients := make([][2]*websocket.Conn, maxCount)
	closeAll := func() {
		parallelLoad(t, 0, len(clients), func(i int) error {
			for _, ws := range clients[i] {
				if ws != nil {
					_ = ws.CloseNow()
				}
			}
			return nil
		})
	}
	defer closeAll()
	var baseline processSample
	prior := 0
	levels := []int{0}
	if maxCount > 1000 {
		levels = append(levels, 1000)
	}
	levels = append(levels, maxCount)
	for _, count := range levels {
		began := time.Now()
		parallelLoad(t, prior, count, func(i int) error {
			ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
			defer stop()
			pair, e := clientPair(ctx, cfg, windows.URL, devices.URL, i)
			clients[i] = pair
			return e
		})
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
			parallelLoad(t, 0, count, func(i int) error {
				ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
				defer stop()
				for _, ws := range clients[i] {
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
		for range 2 {
			heartbeat()
		}
		idle := step("sample")
		active := step("start")
		heartbeat()
		busy := step("batch")
		if gw.stats()["active_publish_streams"] != 4 || active.WorkerStreams != 4 || busy.WorkerStreams != 4 {
			t.Fatal("wrong active stream budget")
		}
		step("end")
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
		if count == 0 {
			baseline = released
		}
		for _, sample := range []processSample{idle, released} {
			if sample.WorkerFD > baseline.WorkerFD+1 || sample.WorkerGoroutines > baseline.WorkerGoroutines+2 || sample.WorkerStreams != 0 {
				t.Fatal("Worker resources increased", sample, baseline)
			}
		}
		raw, _ := json.Marshal(map[string]any{"windows": count, "devices": count, "heartbeat": cycle.String(), "idle": idle, "active": busy, "released": released, "gateway": stats})
		t.Log(string(raw))
	}
}
