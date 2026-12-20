package gateway

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"

	"github.com/lobehub/lobehub-go/internal/device"
)

// A host must see the capabilities of the endpoint it actually targets.
// Both the direct socket and the private bridge include the authorized
// directory marker only after explicit opt-in by this device connection.
func TestDirectoryAndTerminalTransports(t *testing.T) {
	for _, mode := range []string{"standalone", "edge"} {
		t.Run(mode, func(t *testing.T) {
			secret := func() string { return rand.Text() + rand.Text() }
			key := secret()
			cfg := Config{Mode: "standalone", JWTSecret: key, ServiceToken: secret(), AdminToken: secret()}
			endpoint := ""
			if mode == "edge" {
				root := os.Getenv("LOOP_GATEWAY_FIXTURES")
				if root == "" {
					t.Skip("set LOOP_GATEWAY_FIXTURES to a trusted local checkout")
				}
				root, err := filepath.Abs(root)
				if err != nil {
					t.Fatal(err)
				}
				cfg.Mode = "hybrid"
				cfg.DeviceBridge = startPeer(t, root, "device", `{"keys":[]}`, key)
				endpoint = cfg.DeviceBridge.URL
			} else {
				cfg.DeviceJournal = filepath.Join(t.TempDir(), "devices.db")
				cfg.HostURL = "http://127.0.0.1:1"
				cfg.ReceiptToken = secret()
			}
			gw := replica(t, cfg)
			if endpoint == "" {
				endpoint = gw.url
			}
			target := device.Target{UserID: "pty-user", DeviceID: "test-machine"}
			client := device.Client{BaseURL: gw.url, ServiceToken: cfg.ServiceToken}
			proof := func(aud, body string) string {
				now := time.Now().Unix()
				claims := jwt.MapClaims{"iss": ticketIssuer, "aud": ticketIssuer + ":" + aud, "sub": target.UserID, "deviceId": target.DeviceID, "iat": now, "exp": now + 30, "jti": rand.Text()}
				if body != "" {
					s := sha256.Sum256([]byte(body))
					claims["bodyDigest"] = hex.EncodeToString(s[:])
				}
				auth, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
				if err != nil {
					t.Fatal(err)
				}
				return auth
			}
			connect := func(capabilities map[string]any) *websocket.Conn {
				ws, _, err := websocket.Dial(t.Context(), endpoint+"/ws?engine=go-v1&deviceId="+target.DeviceID+"&userId="+target.UserID+"&channel=cli", nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { ws.CloseNow() })
				write(t, ws, map[string]any{"type": "auth", "tokenType": "jwt", "token": proof("device", ""), "capabilities": capabilities})
				read(t, ws, "auth_success")
				return ws
			}
			lookup := func() string {
				items, err := client.LookupMany(t.Context(), target.UserID, "", []string{target.DeviceID, "offline"})
				if err != nil || len(items) != 2 || !items[0].Online || items[1].Online || items[1].Channel != "" {
					t.Fatal("unbound directory", err)
				}
				return string(device.PublicCapabilities(items[0].Capabilities, items[0].Channel))
			}
			const body = `{"method":"createTerminalSession","params":{"cols":80,"rows":20}}`
			post := func(token string) (int, string) {
				req, err := http.NewRequestWithContext(t.Context(), "POST", strings.Replace(endpoint, "ws", "http", 1)+"/loop/v1/terminal-rpc", bytes.NewBufferString(body))
				if err != nil {
					return 0, ""
				}
				req.Header.Set("Authorization", "Bearer "+token)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return 0, ""
				}
				defer resp.Body.Close()
				var opened struct{ Data struct{ ID string } }
				if resp.StatusCode == 200 {
					_ = json.NewDecoder(resp.Body).Decode(&opened)
				}
				return resp.StatusCode, opened.Data.ID
			}
			old := connect(map[string]any{"loopPtyV1": "cli", "loopDirectoryV1": "true", "private": "hide"})
			if got := lookup(); got != "{}" {
				t.Fatal("older client advertised capabilities", got)
			}
			if status, _ := post(proof("terminal-rpc", body)); status != 412 {
				t.Fatal("ungated terminal", status)
			}
			old.CloseNow()
			ws := connect(map[string]any{"loopPtyV1": "desktop", "loopDirectoryV1": true, "terminalRpc": true, "loopMcpV1": true, "private": "hide"})
			if got := lookup(); got != `{"loopDirectoryV1":true,"loopMcpV1":true,"loopPtyV1":"cli"}` {
				t.Fatal("incorrect public projection", got)
			}
			token := proof("terminal-rpc", body)
			result := make(chan bool, 1)
			go func() { code, id := post(token); result <- code == 200 && strings.HasPrefix(id, "pty_") }()
			msg := read(t, ws, "rpc_request")
			if msg["method"] != "createTerminalSession" {
				t.Fatal("unexpected method")
			}
			write(t, ws, map[string]any{"type": "rpc_response", "requestId": msg["requestId"], "result": map[string]any{"success": true, "data": map[string]any{"id": "raw-device-id", "client": "cli", "cwd": "/demo", "shell": "sh", "pid": 42}}})
			if !<-result {
				t.Fatal("missing bound session")
			}
			if code, _ := post(token); code != 409 {
				t.Fatal("replayed terminal creation", code)
			}
		})
	}
}
