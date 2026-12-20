package worker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/device"
)

const deviceMCPFeature = "mcp.device.v1"

func isDeviceMCP(def *v1.ToolDefinition) bool {
	return def.GetExecutor() == "device" && len(def.Scopes) >= 3 && def.Scopes[0] == "mcp" && def.Scopes[2] == deviceMCPFeature
}

// The device redeems this one-purpose proof directly at the host. Neither
// the raw action grant nor connector credentials are copied to a gateway.
func prepareDeviceMCP(req *device.Request, info device.Info, grant string) bool {
	var flags struct {
		LoopMCP bool `json:"loopMcpV1"`
	}
	if grant == "" || req.ActionID == "" || req.DispatchID == "" || json.Unmarshal(info.Capabilities, &flags) != nil || !flags.LoopMCP {
		return false
	}
	mac := hmac.New(sha256.New, []byte(grant))
	mac.Write([]byte("lobehub.loop.v1.device-mcp"))
	args, err := json.Marshal(map[string]string{"actionId": req.ActionID, "dispatchId": req.DispatchID, "proof": hex.EncodeToString(mac.Sum(nil))})
	if err != nil {
		return false
	}
	req.Identifier, req.ToolName, req.Arguments = "lobe-device-mcp", "execute", args
	return true
}
