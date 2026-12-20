package worker

import (
	"bytes"
	"encoding/json"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

func TestDeviceMCPProof(t *testing.T) {
	def := &v1.ToolDefinition{Executor: "device", Scopes: []string{"mcp", "builtin", deviceMCPFeature}}
	if !isDeviceMCP(def) || isDeviceMCP(&v1.ToolDefinition{Executor: "adapter", Scopes: def.Scopes}) {
		t.Fatal("untrusted executor")
	}
	req := device.Request{ActionID: "id", DispatchID: "dispatch", Arguments: json.RawMessage(`{"key":"private"}`)}
	for _, caps := range []string{`{}`, `{"loopMcpV1":false}`, `{"loopMcpV1":"true"}`, `{"LOOPMCPV1":true}`} {
		if prepareDeviceMCP(&req, device.Info{Capabilities: json.RawMessage(caps)}, "grant") {
			t.Fatal("unsupported device")
		}
	}
	if !prepareDeviceMCP(&req, device.Info{Capabilities: json.RawMessage(`{"loopMcpV1":true}`)}, "grant") {
		t.Fatal("supported device")
	}
	if req.ToolName != "execute" || req.Identifier != "lobe-device-mcp" || bytes.Contains(req.Arguments, []byte("private")) || bytes.Contains(req.Arguments, []byte("grant")) {
		t.Fatal("unexpected relay")
	}
	var body map[string]string
	if err := json.Unmarshal(req.Arguments, &body); err != nil || body["dispatchId"] != "dispatch" || body["actionId"] != "id" || len(body["proof"]) != 64 {
		t.Fatal("invalid proof")
	}
}
