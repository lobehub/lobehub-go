package worker

import (
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func TestDeviceDirectoryOnlyUsesTheClaim(t *testing.T) {
	def := &v1.ToolDefinition{Namespace: "lobe-local-system", Executor: "device", Scopes: []string{"builtin", "builtin"}}
	call := &v1.ToolCall{ArgumentsJson: `{"path":"input.txt","cwd":"/untrusted"}`}
	final := `{"path":"input.txt","cwd":"/authorized"}`
	c := &v1.ClaimResponse{DeviceArgumentsJson: &final}
	args, ok := boundDeviceArgs(def, call, c, true, nil)
	if !ok || string(args) != final || strings.Contains(call.ArgumentsJson, "authorized") {
		t.Fatal("missing or leaked authorized arguments")
	}
	for _, bad := range []*string{nil, proto.String("null"), proto.String("[]"), proto.String("{"), proto.String(`{"path":"` + strings.Repeat("x", 256<<10) + `"}`)} {
		if _, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{DeviceArgumentsJson: bad}, true, nil); ok {
			t.Fatal("invalid grant authorized")
		}
	}
	if _, ok := boundDeviceArgs(def, call, c, false, nil); ok {
		t.Fatal("directory feature not negotiated")
	}
	bounded := &v1.ClaimResponse{DeviceArgumentsJson: proto.String(`{"__loopDirectory":{"root":"/checked","path":"/checked/docs"}}`)}
	for _, raw := range []string{`{}`, `{"loopDirectoryV1":false}`, `{"loopDirectoryV1":"true"}`} {
		if _, ok := boundDeviceArgs(def, call, bounded, true, []byte(raw)); ok {
			t.Fatal("accepted incompatible client after reconnect")
		}
	}
	if _, ok := boundDeviceArgs(def, call, bounded, true, []byte(`{"loopDirectoryV1":true}`)); !ok {
		t.Fatal("bound client rejected")
	}
	def.Scopes = []string{"client", "builtin"}
	if _, ok := boundDeviceArgs(def, call, c, true, nil); ok {
		t.Fatal("untrusted source")
	}
	def.Scopes = []string{"mcp", "mcp", deviceMCPFeature}
	if _, ok := boundDeviceArgs(def, call, c, true, nil); ok {
		t.Fatal("directory leaked to MCP")
	}
	if a, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{}, true, nil); !ok || string(a) != call.ArgumentsJson {
		t.Fatal("MCP grant changed")
	}
}
