package device

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

// LookupMany opens one short-lived WS per authorized discovery page. The
// gateway, including the edge bridge, performs ordinary lookup per candidate.
// Empty pages never enumerate the gateway or establish a connection.
func (c Client) LookupMany(ctx context.Context, user, workspace string, ids []string) ([]Info, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) > 64 {
		return nil, errors.New("device page limit exceeded")
	}
	if len(ids) == 1 {
		info, err := c.Lookup(ctx, Target{UserID: user, WorkspaceID: workspace, DeviceID: ids[0]})
		if err != nil {
			return nil, err
		}
		return []Info{info}, nil
	}
	res, err := c.call(ctx, "lookup_many", Request{Target: Target{UserID: user, WorkspaceID: workspace}, CandidateIDs: ids})
	if err != nil {
		return nil, err
	}
	if len(res.Items) != len(ids) {
		return nil, errors.New("incomplete device lookup")
	}
	for i, id := range ids {
		if res.Items[i].Target != (Target{UserID: user, WorkspaceID: workspace, DeviceID: id}) {
			return nil, errors.New("device lookup target changed")
		}
	}
	return res.Items, nil
}

func lookupMany(parent context.Context, r Request, call func(context.Context, packet) response) response {
	invalid := response{Error: "invalid_candidates"}
	if len(r.CandidateIDs) == 0 || len(r.CandidateIDs) > 64 || r.DeviceID != "" {
		return invalid
	}
	seen := map[string]bool{}
	for _, id := range r.CandidateIDs {
		if !(Target{UserID: r.UserID, WorkspaceID: r.WorkspaceID, DeviceID: id}).valid() || seen[id] {
			return invalid
		}
		seen[id] = true
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	items := make([]Info, len(r.CandidateIDs))
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, id := range r.CandidateIDs {
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			t := Target{UserID: r.UserID, WorkspaceID: r.WorkspaceID, DeviceID: id}
			detail := call(ctx, packet{Type: "lookup", Request: Request{Target: t}})
			if detail.Error != "" || detail.Info.Target != t {
				cancel()
				return
			}
			info := detail.Info
			info.Platform = PublicPlatform(info.Platform)
			info.Channel = ptyChannel(info.Channel)
			info.Capabilities = PublicCapabilities(info.Capabilities, info.Channel)
			info.CapabilitiesHash = ""
			items[i] = info
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return response{Error: "device_lookup_failed"}
	}
	return response{Items: items}
}

func PublicPlatform(platform string) string {
	switch platform {
	case "darwin", "linux", "win32", "android", "ios", "windows", "macos":
		return platform
	}
	return ""
}

func ptyChannel(channel string) string {
	switch channel {
	case "cli", "cli-dev", "desktop", "desktop-dev":
		return channel
	}
	return ""
}

func PublicCapabilities(raw json.RawMessage, channel ...string) json.RawMessage {
	var caps struct {
		Directory bool   `json:"loopDirectoryV1,omitempty"`
		MCP       bool   `json:"loopMcpV1,omitempty"`
		PTY       string `json:"loopPtyV1,omitempty"`
		Streaming *struct {
			Desktop   bool `json:"desktop"`
			Simulator bool `json:"simulator"`
		} `json:"streaming,omitempty"`
	}
	if len(raw) > 32<<10 || len(raw) > 0 && json.Unmarshal(raw, &caps) != nil {
		return json.RawMessage("{}")
	}
	// The gateway connection chooses the PTY host. Ignore any attempt to
	// self-advertise this server capability in an arbitrary device payload.
	caps.PTY = ""
	if len(channel) == 1 {
		caps.PTY = ptyChannel(channel[0])
	}
	out, _ := json.Marshal(caps)
	return out
}
