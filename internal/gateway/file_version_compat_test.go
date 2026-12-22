package gateway

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"github.com/lobehub/lobehub-go/internal/testredis"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/lobehub/lobehub-go/internal/device"
)

// Tests the shipping TS service proof, device client, physical file check,
// and both independent transports. The mutation callback only writes under
// the test's temp directory and is counted independently of tool replies.
func TestProductFileVersion(t *testing.T) {
	oss := os.Getenv("LOBEHUB_CHECKOUT")
	if oss == "" {
		t.Skip("set LOBEHUB_CHECKOUT to a trusted client checkout")
	}
	script, err := filepath.Abs("testdata/file_version.ts")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"standalone", "edge"} {
		t.Run(mode, func(t *testing.T) {
			secret := func() string { return rand.Text() + rand.Text() }
			cfg := Config{Mode: "standalone", JWTSecret: secret(), ServiceToken: secret(), AdminToken: secret()}
			endpoint := ""
			if mode == "edge" {
				root := os.Getenv("LOOP_GATEWAY_FIXTURES")
				if root == "" {
					t.Skip("set LOOP_GATEWAY_FIXTURES for a local edge peer")
				}
				cfg.Mode = "hybrid"
				cfg.DeviceBridge = startPeer(t, root, "device", `{"keys":[]}`, cfg.JWTSecret)
				endpoint = strings.Replace(cfg.DeviceBridge.URL, "ws", "http", 1)
			} else {
				cfg.CheckpointRedisURL, cfg.DeploymentID = testredis.URL(t), rand.Text()
				cfg.HostURL = "http://127.0.0.1:1"
				cfg.ReceiptToken = secret()
			}
			gw := replica(t, cfg)
			if endpoint == "" {
				endpoint = gw.url
			}
			target := device.Target{UserID: "owner", DeviceID: "test"}
			client := device.Client{ServiceToken: cfg.ServiceToken, BaseURL: gw.url}
			now := time.Now().Unix()
			ticket, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iss": ticketIssuer, "aud": ticketIssuer + ":device", "sub": target.UserID, "deviceId": target.DeviceID, "iat": now, "exp": now + 60}).SignedString([]byte(cfg.JWTSecret))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			started := time.Now()
			cmd := exec.CommandContext(ctx, "bun", "--no-env-file", script)
			cmd.Dir = oss
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "TEST_GATEWAY=" + endpoint, "TEST_TICKET=" + ticket, "TEST_KEY=" + cfg.JWTSecret, "SCRATCH=" + t.TempDir()}
			cmd.Stderr = os.Stderr
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					cancel()
					in.Close()
					cmd.Wait()
				}
			}()
			scan := bufio.NewScanner(out)
			for i := 0; i < 6; i++ {
				var step struct {
					API      string
					Input    json.RawMessage
					Replaced bool
				}
				if !scan.Scan() || json.Unmarshal(scan.Bytes(), &step) != nil {
					t.Fatal("missing signed probe", i)
				}
				info, e := client.Lookup(ctx, target)
				if e != nil || !info.Online || !strings.Contains(string(device.PublicCapabilities(info.Capabilities, info.Channel)), `"loopFileVersionV1":true`) {
					t.Fatal("version capability missing", e)
				}
				id := fmt.Sprint(i)
				req := device.Request{
					Target: target, SessionEpoch: info.SessionEpoch, CapabilitiesHash: info.CapabilitiesHash,
					OperationID: "op_go_file", ActionID: "a" + id, DispatchID: "d" + id, ToolCallID: "t" + id,
					Identifier: "lobe-local-system", ToolName: step.API, Arguments: step.Input, DeadlineMS: time.Now().Add(time.Minute).UnixMilli(),
				}
				var reply struct{ Success *bool }
				result, e := client.Dispatch(ctx, req)
				if e != nil || result.Status != "completed" || json.Unmarshal(result.Result, &reply) != nil || reply.Success == nil || *reply.Success == step.Replaced {
					t.Fatalf("%s replaced=%t did not enforce its approval, status=%q, error=%v", step.API, step.Replaced, result.Status, e)
				}
				if _, err = io.WriteString(in, "done\n"); err != nil {
					t.Fatal(err)
				}
			}
			if !scan.Scan() || scan.Text() != "verified" {
				t.Fatal("write count verification failed")
			}
			t.Logf("client reports completed after %s", time.Since(started).Round(time.Millisecond))
			in.Close()
			if err = cmd.Wait(); err != nil {
				t.Fatal(err)
			}
			t.Log("6 signed previews, 3 regular-file replacements denied, 3 unchanged controls applied, 0 unauthorized writes")
		})
	}
}
