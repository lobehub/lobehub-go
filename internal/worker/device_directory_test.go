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
	for _, raw := range []string{`{}`, `{"loopDirectoryV1":false}`, `{"loopDirectoryV1":"true"}`, `{"LOOPDIRECTORYV1":true}`} {
		if _, ok := boundDeviceArgs(def, call, bounded, true, []byte(raw)); ok {
			t.Fatal("accepted incompatible client after reconnect")
		}
	}
	for _, raw := range []string{
		`{"__loopDirectory":{"Root":"/wrong","Path":"/wrong"}}`,
		`{"__LOOPDIRECTORY":{"root":"/wrong","path":"/wrong"}}`,
		`{"__loopDirectory":{"root":"/wrong","path":"/wrong","extra":true}}`,
		`{"__loopDirectory":{"root":"/wrong","path":"\u0000"}}`,
	} {
		if _, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{DeviceArgumentsJson: &raw}, true, []byte(`{"loopDirectoryV1":true}`)); ok {
			t.Fatal("accepted an ambiguous physical path grant")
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

func TestWriteRequiresFrozenFileVersion(t *testing.T) {
	caps := []byte(`{"loopDirectoryV1":true,"loopFileVersionV1":true}`)
	call := &v1.ToolCall{ArgumentsJson: `{"path":"a.txt"}`}
	def := &v1.ToolDefinition{ApiName: "writeFile", Namespace: "lobe-local-system", Executor: "device", Scopes: []string{"builtin", "builtin"}}
	for _, raw := range []string{
		`{"path":"/scope/a.txt"}`,
		`{"path":"/scope/a.txt","__loopDirectory":{"root":"/scope","path":"/scope"}}`,
		`{"path":"/scope/a.txt","__loopDirectory":{"root":"/scope","path":"/scope","resourceVersion":"bad"}}`,
	} {
		if _, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{DeviceArgumentsJson: &raw}, true, caps); ok {
			t.Fatal("write allowed without an authorized file version")
		}
	}
	checked := `{"path":"/scope/a.txt","content":"body","__loopDirectory":{"root":"/scope","path":"/scope","resourceVersion":"` + strings.Repeat("a", 64) + `"}}`
	claim := &v1.ClaimResponse{DeviceArgumentsJson: &checked}
	if _, ok := boundDeviceArgs(def, call, claim, true, []byte(`{"loopDirectoryV1":true}`)); ok {
		t.Fatal("write allowed on older client")
	}
	if got, ok := boundDeviceArgs(def, call, claim, true, caps); !ok || string(got) != checked {
		t.Fatal("approved version did not reach endpoint")
	}
}

func TestDeviceScriptUsesOnlyTheApprovedCommand(t *testing.T) {
	def := &v1.ToolDefinition{Namespace: "builtin-skills", ApiName: "execScript", Executor: "device", ApprovalRequired: true, Scopes: []string{"builtin", "builtin", "skill.device.v1"}}
	call := &v1.ToolCall{ArgumentsJson: `{"command":"pwd","description":"Show the directory"}`}
	final := `{"command":"pwd","cwd":"/checked","__loopDirectory":{"root":"/checked","path":"/checked"},"__loopSkill":[]}`
	approved := &v1.ClaimResponse{DeviceArgumentsJson: &final}
	caps := []byte(`{"loopDirectoryV1":true,"loopSkillV1":true}`)
	if args, ok := boundDeviceArgs(def, call, approved, true, caps); !ok || string(args) != final {
		t.Fatal("missing approved skill command")
	}
	for _, capability := range []string{`{}`, `{"loopDirectoryV1":true}`, `{"loopSkillV1":true}`} {
		if _, ok := boundDeviceArgs(def, call, approved, true, []byte(capability)); ok {
			t.Fatal("device lost support")
		}
	}
	if _, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{}, true, caps); ok {
		t.Fatal("a repeated claim became a dispatch")
	}
	for _, raw := range []string{`{"command":"x"}`, `{"command":"x","__loopSkill":null}`, `{"command":"x","__loopSkill":[],"__loopDirectory":{}}`} {
		if _, ok := boundDeviceArgs(def, call, &v1.ClaimResponse{DeviceArgumentsJson: &raw}, true, caps); ok {
			t.Fatal("malformed skill grant")
		}
	}
	def.DeviceOwnerId = "other"
	if _, ok := boundDeviceArgs(def, call, approved, true, caps); ok {
		t.Fatal("a shared device received a private skill")
	}
}
