package worker

import (
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"google.golang.org/protobuf/proto"
)

func TestWorkspaceDeviceNeedsExplicitOwnerAndAuthority(t *testing.T) {
	tr := localJournal(t)
	tr.j.Workspace = "ws"
	tr.input.Plan.Features = []string{workspaceDeviceFeature}
	trusted := &v1.ToolDefinition{DeviceOwnerId: "machine-owner", DeviceGrantRevision: "v2", Namespace: "lobe-local-system", Scopes: []string{"builtin", "builtin"}, Executor: "device", Target: "same-id"}
	if !tr.permittedDeviceOwner(trusted, "machine-owner") {
		t.Fatal("valid workspace grant denied")
	}
	for name, change := range map[string]func(*v1.ToolDefinition){
		"lostGrant":            func(def *v1.ToolDefinition) { def.DeviceGrantRevision = "" },
		"privateConnector":     func(def *v1.ToolDefinition) { def.Scopes[0] = "connector" },
		"mcp":                  func(def *v1.ToolDefinition) { def.Scopes = append(def.Scopes, deviceMCPFeature) },
		"browser":              func(def *v1.ToolDefinition) { def.Executor = "browser" },
		"controller":           func(def *v1.ToolDefinition) { def.Namespace = "lobe-remote-device" },
		"differentDeviceOwner": func(def *v1.ToolDefinition) { def.DeviceOwnerId = "third-party" },
	} {
		d := proto.CloneOf(trusted)
		change(d)
		if tr.permittedDeviceOwner(d, "machine-owner") {
			t.Errorf("allowed %s", name)
		}
	}
	if tr.permittedDeviceOwner(trusted, "") {
		t.Fatal("granted device became personal")
	}
	tr.j.Scope = "visitor"
	if tr.permittedDeviceOwner(trusted, "machine-owner") {
		t.Fatal("visitor acquired workspace machine")
	}
	tr.j.Scope = ""
	tr.j.Workspace = ""
	if tr.permittedDeviceOwner(trusted, "machine-owner") {
		t.Fatal("shared authority without workspace")
	}
	tr.j.Workspace = "ws"
	tr.input.Plan.Features = nil
	if tr.permittedDeviceOwner(trusted, "machine-owner") {
		t.Fatal("unnegotiated workspace grant")
	}
}

func TestWorkspaceDeviceOwnerIsNotTheTurnActor(t *testing.T) {
	tr := localJournal(t)
	tr.j.Workspace = "ws"
	p := &v1.Proposal{ActionId: "a", DispatchId: "d", Call: fakeCall("call"), Target: "same-id", DeviceOwnerId: "machine-owner"}
	req := tr.boundRequest(p, deviceBinding{Route: 7, Session: 8})
	if req.UserID != "machine-owner" || req.WorkspaceID != "ws" || req.DeviceID != "same-id" || tr.j.User != "user" {
		t.Fatal("device subject not isolated")
	}
	view := tr.newView(tr.j)
	view.action(t.Context(), nil, tr.j, &v1.Action{Proposal: p, Executor: "device", Status: "claimed"})
	data, err := json.Marshal(view.data)
	if err != nil || len(view.data.Actions) != 1 || strings.Contains(string(data), "machine-owner") || p.DeviceOwnerId != "machine-owner" {
		t.Fatal("private authority leaked or lost")
	}
}
