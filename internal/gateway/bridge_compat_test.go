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
	"strconv"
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
func startPeer(t *testing.T, root, role, jwks, ticketSecret string) *bridge.Config {
	t.Helper()
	return startPeerRevision(t, root, role, jwks, ticketSecret, t.TempDir(), 1)
}

func startPeerRevision(t *testing.T, root, role, jwks, ticketSecret, temp string, revision uint64) *bridge.Config {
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
	token := rand.Text() + rand.Text()
	vars := map[string]string{
		"LOOP_" + strings.ToUpper(role) + "_BRIDGE_TOKEN":   token,
		"LOOP_" + strings.ToUpper(role) + "_BRIDGE_VERSION": strconv.FormatUint(revision, 10),
		"SERVICE_TOKEN": rand.Text() + rand.Text(), "ADMIN_TOKEN": rand.Text() + rand.Text(),
		"LOOP_DEVICE_RECEIPT_TOKEN": rand.Text() + rand.Text(),
		"LOOP_GATEWAY_JWT_SECRET":   ticketSecret,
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
	return &bridge.Config{URL: "ws://" + addr, Role: role, Token: token, Version: revision, Idle: 250 * time.Millisecond}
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
	ticketSecret := rand.Text() + rand.Text()
	agent := startPeer(t, root, "agent", keys, ticketSecret)
	dev := startPeer(t, root, "device", keys, ticketSecret)
	cfg := Config{ServiceToken: rand.Text() + rand.Text(), AdminToken: rand.Text() + rand.Text(), JWTSecret: ticketSecret, AgentBridge: agent, DeviceBridge: dev}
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
	sign := func(scope, operationID, subject string) string {
		t.Helper()
		auth := jwt.MapClaims{"aud": ticketAudience, "iss": ticketIssuer, "sub": subject, "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix()}
		if scope != "" {
			auth["scope"] = scope
			auth["operationId"] = operationID
		}
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, auth).SignedString([]byte(ticketSecret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	browser := dial(agent.URL + "/v2/ws?clientId=test&token=" + sign("", "", "alice"))
	read(t, browser, "ready")
	legacy := dial(dev.URL + "/ws?deviceId=laptop&userId=alice&platform=test")
	write(t, legacy, map[string]string{"type": "auth", "token": token, "tokenType": "jwt"})
	read(t, legacy, "auth_success")
	if gw.stats()["bridges"] != 0 {
		t.Fatal("online users opened a bridge")
	}
	client := device.Client{BaseURL: ts.URL, ServiceToken: cfg.ServiceToken}
	target := device.Target{UserID: "alice", DeviceID: "laptop"}
	if info, e := client.Lookup(ctx, target); e != nil || info.Online {
		t.Fatal("legacy authentication must not authorize loop tools", e)
	}
	deviceTicket := func(kind string) string {
		t.Helper()
		claims := jwt.MapClaims{"aud": ticketIssuer + ":" + kind, "iss": ticketIssuer, "sub": "alice", "deviceId": "laptop",
			"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix()}
		if kind == "terminal" {
			claims["terminalId"] = "shell"
			claims["access"] = "write"
		}
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(ticketSecret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	executor := dial(dev.URL + "/ws?engine=go-v1&deviceId=laptop&userId=alice&platform=test")
	write(t, executor, map[string]string{"type": "auth", "token": deviceTicket("device"), "tokenType": "jwt"})
	read(t, executor, "auth_success")
	write(t, executor, map[string]string{"type": "heartbeat"})
	read(t, executor, "heartbeat_ack")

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
	publish(t, p, "history", json.RawMessage(`{"operationId":"op_go_peer","type":"loop_view","data":{"scope":"workspace","turn":"op_go_peer","generation":1,"epoch":1,"viewSeq":1,"eventId":"history","baseRev":2,"entity":"private","entityVersion":1,"kind":"history.committed","payload":{"historyRev":3,"args":"private"}}}`))
	member := dial(agent.URL + "/v2/ws?clientId=member&token=" + sign("workspace", init.OperationID, "reader"))
	read(t, member, "ready")
	write(t, member, request{Type: "subscribe", OperationID: init.OperationID})
	projected := string(encode(read(t, member, "agent_event")))
	if strings.Contains(projected, "private") || !strings.Contains(projected, "historyRev") {
		t.Fatalf("invalid workspace projection: %s", projected)
	}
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
	for gw.stats()["bridges"] > 0 || gw.stats()["bridge_idle_closes"] < 2 {
		if time.Now().After(deadline) {
			t.Fatal("idle bridge not reclaimed")
		}
		time.Sleep(25 * time.Millisecond)
	}
	stats := gw.stats()
	metrics := string(adminRead(t, &testServer{Server: gw, url: ts.URL}, "/metrics", "", 200))
	for _, role := range []string{"agent", "device"} {
		prefix := "bridge_" + role + "_"
		if stats[prefix+"handshakes"] == 0 || stats[prefix+"idle_closes"] == 0 || stats[prefix+"sent_frames"] == 0 ||
			stats[prefix+"acknowledged"] != stats[prefix+"sent_frames"] || stats[prefix+"received_bytes"] == 0 ||
			stats[prefix+"window_capacity_bytes"] != 0 || stats[prefix+"idle_milliseconds"] == 0 {
			t.Fatal("invalid per-role budget", stats)
		}
		if !strings.Contains(metrics, `loop_gateway_peer_sent_frames_total{role="`+role+`"} `) || strings.Contains(metrics, init.OperationID) {
			t.Fatal("invalid metric dimensions")
		}
	}
	if got, e := client.Probe(ctx, r); e != nil || got.Status != "completed" {
		t.Fatal(got, e)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http"+strings.TrimPrefix(dev.URL, "ws")+"/api/exec/open", strings.NewReader(`{"deviceId":"laptop"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+deviceTicket("terminal"))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var opened struct{ SessionID, SessionToken, ClientToken, RelayPath string }
	if res.StatusCode != 200 || json.NewDecoder(res.Body).Decode(&opened) != nil || opened.SessionID != "shell" || opened.RelayPath != "/loop/v1/terminals/shell" {
		t.Fatalf("terminal session failed, status %d", res.StatusCode)
	}
	command := read(t, executor, "exec_session_open")
	if opened.SessionToken == "" || command["sessionToken"] != opened.SessionToken {
		t.Fatal("terminal handshake mismatch")
	}
	attach := func(role, token string) *websocket.Conn {
		t.Helper()
		ws, _, err := websocket.Dial(ctx, dev.URL+opened.RelayPath+"?role="+role, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ws.CloseNow() })
		return ws
	}
	host := attach("device", command["deviceToken"].(string))
	shell := attach("client", opened.ClientToken)
	for _, pair := range [][2]*websocket.Conn{{shell, host}, {host, shell}} {
		if err := pair[0].Write(ctx, websocket.MessageBinary, []byte{42}); err != nil {
			t.Fatal(err)
		}
		if kind, data, e := pair[1].Read(ctx); e != nil || kind != websocket.MessageBinary || len(data) != 1 || data[0] != 42 {
			t.Fatal("unexpected terminal payload", e)
		}
	}
	// WebSocket.Close waits for the reciprocal close frame. Force-closing
	// the TCP socket or terminating the application would mask a stuck peer.
	peers := map[string]*websocket.Conn{"terminal": shell, "owner": browser, "workspace": member}
	for _, side := range []*bridge.Config{agent, dev} {
		resource := init.OperationID
		if side.Role == "device" {
			resource = "user:alice"
		}
		path := "/internal/loop/v1/ws?protocol=1&routeVersion=1&scope=alice&target=" + resource
		ws, _, e := websocket.Dial(ctx, side.URL+path, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + side.Token}}})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { ws.CloseNow() })
		read(t, ws, "hello")
		peers[side.Role+"-bridge"] = ws
	}
	done := make(chan struct{}, len(peers))
	closePeer := func(name string, ws *websocket.Conn) {
		started := time.Now()
		err := ws.Close(websocket.StatusNormalClosure, "done")
		elapsed := time.Since(started)
		if err != nil || elapsed > time.Second*2 {
			t.Errorf("%s close handshake: %v after %s", name, err, elapsed)
		} else {
			t.Logf("%s closed in %s", name, elapsed)
		}
	}
	for name, conn := range peers {
		go func() { closePeer(name, conn); done <- struct{}{} }()
	}
	for range peers {
		<-done
	}
	closePeer("executor", executor)
}
