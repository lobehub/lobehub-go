package gateway

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/lobehub/lobehub-go/internal/bridge"
	"github.com/lobehub/lobehub-go/internal/device"
)

// Optional real-peer integration. The fixtures contain local DO bindings and
// migrations only. Do not inherit deployment configuration, secrets or routes.
func startPeer(t *testing.T, root, role, jwks string) *bridge.Config {
	t.Helper()
	dir := filepath.Join(root, role+"-gateway")
	cfg, err := os.ReadFile(filepath.Join(dir, "test", "loop-fixture.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Date       string          `json:"compatibility_date"`
		Objects    json.RawMessage `json:"durable_objects"`
		Migrations json.RawMessage `json:"migrations"`
	}
	if err = json.Unmarshal(cfg, &fixture); err != nil {
		t.Fatal(err)
	}
	temp := t.TempDir()
	token := rand.Text() + rand.Text()
	vars := map[string]string{
		"LOOP_" + strings.ToUpper(role) + "_BRIDGE_TOKEN": token,
		"SERVICE_TOKEN": rand.Text() + rand.Text(), "ADMIN_TOKEN": rand.Text() + rand.Text(),
		"LOOP_DEVICE_RECEIPT_TOKEN": rand.Text() + rand.Text(),
		"LOOP_DEVICE_RECEIPT_URL":   "https://127.0.0.1:1/api/agent/device-tool-completion",
		"LOBE_API_BASE_URL":         "http://127.0.0.1:1", "JWKS_PUBLIC_KEY": jwks,
	}
	raw := encode(map[string]any{
		"name": "loop-test-" + role, "main": filepath.Join(dir, "src", "index.ts"),
		"compatibility_date": fixture.Date, "durable_objects": fixture.Objects, "migrations": fixture.Migrations,
		"vars": vars,
	})
	if err = os.WriteFile(filepath.Join(temp, "wrangler.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(dir, "node_modules", ".bin", "wrangler"), "dev", "--local", "--config", "wrangler.json", "--ip", "127.0.0.1", "--port", port, "--inspector-port", "0", "--log-level", "error")
	cmd.Dir = temp
	cmd.Env = []string{"CI=true", "HOME=" + temp, "PATH=" + os.Getenv("PATH"), "WRANGLER_SEND_METRICS=false"}
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	for {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/health", nil)
		if err != nil {
			t.Fatal(err)
		}
		if res, e := http.DefaultClient.Do(req); e == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s did not become ready", role)
		case <-done:
			t.Fatalf("%s peer stopped", role)
		case <-time.After(100 * time.Millisecond):
		}
	}
	return &bridge.Config{URL: "ws://" + addr, Role: role, Token: token, Version: 1, Idle: 250 * time.Millisecond}
}

func TestLocalGatewayPeers(t *testing.T) {
	root := os.Getenv("LOOP_GATEWAY_FIXTURES")
	if root == "" {
		t.Skip("set LOOP_GATEWAY_FIXTURES to a directory of trusted, installed gateway checkouts")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keys := string(encode(map[string]any{"keys": []map[string]string{{
		"alg": "RS256", "kty": "RSA", "e": "AQAB", "n": base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
	}}}))
	now := time.Now()
	token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Subject: "alice", Audience: jwt.ClaimStrings{"urn:lobehub:chat"},
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(5 * time.Minute)),
	}).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	agent := startPeer(t, root, "agent", keys)
	dev := startPeer(t, root, "device", keys)
	cfg := Config{ServiceToken: rand.Text() + rand.Text(), JWTSecret: rand.Text() + rand.Text(), AgentBridge: agent, DeviceBridge: dev}
	gw, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(gw)
	defer ts.Close()
	defer gw.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dial := func(addr string) *websocket.Conn {
		ws, _, err := websocket.Dial(ctx, addr, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ws.CloseNow() })
		return ws
	}
	browser := dial(agent.URL + "/v2/ws?clientId=test&token=" + token)
	read(t, browser, "ready")
	executor := dial(dev.URL + "/ws?deviceId=laptop&userId=alice&platform=test")
	write(t, executor, map[string]string{"type": "auth", "token": token, "tokenType": "jwt"})
	read(t, executor, "auth_success")
	if gw.stats()["bridges"] != 0 {
		t.Fatal("online users opened a bridge")
	}

	init := Init{OperationID: "op_go_peer", StreamID: "s1", Epoch: 1, UserID: "alice", AgentID: "agent", TopicID: "topic", RouteVersion: 1}
	p, err := Open(ctx, ts.URL, cfg.ServiceToken, init)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	payload := func(typ string) json.RawMessage {
		return encode(map[string]any{"operationId": init.OperationID, "type": typ, "timestamp": 42, "stepIndex": 0, "data": map[string]string{"content": "ok", "reason": "done"}})
	}
	publish(t, p, "delta", payload("stream_chunk"))
	publish(t, p, "delta", payload("stream_chunk"))
	if err = p.End(ctx, "terminal", payload("agent_runtime_end")); err != nil {
		t.Fatal(err)
	}
	write(t, browser, request{Type: "subscribe", OperationID: init.OperationID})
	var events int
	for {
		_, data, err := browser.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var msg struct{ Type, OperationID string }
		if json.Unmarshal(data, &msg) != nil {
			t.Fatal("invalid browser payload")
		}
		if msg.OperationID != init.OperationID {
			continue
		}
		if msg.Type == "agent_event" {
			events++
		}
		if msg.Type == "session_complete" {
			break
		}
	}
	if events != 2 {
		t.Fatalf("unexpected agent events %d", events)
	}
	client := device.Client{BaseURL: ts.URL, ServiceToken: cfg.ServiceToken}
	target := device.Target{UserID: "alice", DeviceID: "laptop"}
	info, err := client.Lookup(ctx, target)
	if err != nil || !info.Online {
		t.Fatal(info, err)
	}
	r := device.Request{Target: target, SessionEpoch: info.SessionEpoch, CapabilitiesHash: info.CapabilitiesHash, ActionID: "a", DispatchID: "d", OperationID: init.OperationID, ToolCallID: "t", ToolName: "query", Identifier: "local", Arguments: json.RawMessage(`{}`), DeadlineMS: time.Now().Add(time.Minute).UnixMilli()}
	result := make(chan device.Result, 1)
	go func() { res, _ := client.Dispatch(ctx, r); result <- res }()
	call := read(t, executor, "tool_call_request")
	write(t, executor, map[string]any{"type": "tool_call_response", "requestId": call["requestId"], "result": map[string]any{"success": true, "content": "done"}})
	if got := <-result; got.Status != "completed" {
		t.Fatal(got)
	}
	if got, e := client.Dispatch(ctx, r); e != nil || got.Status != "completed" {
		t.Fatal(got, e)
	}
	deadline := time.Now().Add(3 * time.Second)
	for gw.stats()["bridges"] > 0 {
		if time.Now().After(deadline) {
			t.Fatal("idle bridge not reclaimed")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got, e := client.Probe(ctx, r); e != nil || got.Status != "completed" {
		t.Fatal(got, e)
	}
}
