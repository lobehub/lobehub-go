package store

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The cases were recorded by scripts/record-access.mts. ACCESS_CASES replaces
// them with a larger set.
func TestAccessMatchesLobeHub(t *testing.T) {
	s := open(t)
	cases, n, passed := recorded(t, "ACCESS_CASES", "testdata/access.jsonl.gz"), 0, 0
	s.exec(t, `INSERT INTO users (id) VALUES ('me'), ('peer'), ('visitor')`)
	s.exec(t, `INSERT INTO rbac_permissions (id, code, name, category, is_active) SELECT c, c, c, 'c', c <> 'ai_model:invoke:owner' FROM unnest(ARRAY[
		'ai_model:invoke:all', 'ai_model:invoke:owner', 'agent:update:all', 'agent:update:owner', 'agent:read:all']) c`)
	tables := []string{
		"workspaces", "workspace_members", "agents", "chat_groups", "chat_groups_agents", "topics", "threads", "agent_shares",
		"resource_permissions", "rbac_roles", "rbac_role_permissions", "rbac_user_roles", "devices",
	}
	for ; cases.More(); n++ {
		var c struct {
			Allowed  bool
			Device   string
			Enrolled []string
			Scope    json.RawMessage
			Tables   map[string][]map[string]any
		}
		check(t, cases.Decode(&c))
		s.exec(t, `DELETE FROM rbac_user_roles`)
		s.fill(t, tables, c.Tables)
		scope := &loopv1.TurnScope{}
		check(t, protojson.Unmarshal(c.Scope, scope))
		reason, err := s.Allowed(t.Context(), &loopv1.StartRequest{Scope: scope})
		check(t, err)
		if (reason == "") != c.Allowed {
			t.Errorf("case %d: allowed = %v, got %q\n%s", n, c.Allowed, reason, js(c))
		}
		if c.Allowed {
			passed++
		}
		owner, found, err := s.Device(t.Context(), scope, c.Device)
		check(t, err)
		if found != (c.Enrolled != nil) || found && !slices.Equal(c.Enrolled, []string{owner.UserID, owner.WorkspaceID}) {
			t.Errorf("case %d: device is %v, got %v %v", n, c.Enrolled, owner, found)
		}
		if t.Failed() {
			return
		}
	}
	if n < 200 || passed < n/5 || passed > n*4/5 {
		t.Fatalf("%d of %d cases are allowed", passed, n)
	}
}

// recorded opens the cases of a recorder in scripts. A larger set can be named
// in the environment.
func recorded(t *testing.T, env, path string) *json.Decoder {
	if larger := os.Getenv(env); larger != "" {
		path = larger
	}
	file, err := os.Open(path)
	check(t, err)
	t.Cleanup(func() { file.Close() })
	unzipped, err := gzip.NewReader(file)
	check(t, err)
	return json.NewDecoder(unzipped)
}

func (s *Store) fill(t *testing.T, order []string, tables map[string][]map[string]any) {
	for _, table := range order {
		if len(tables[table]) == 0 {
			continue
		}
		var columns []string
		for name := range tables[table][0] {
			columns = append(columns, `"`+name+`"`)
		}
		list := strings.Join(columns, ", ")
		s.exec(t, fmt.Sprintf(`INSERT INTO %s (%s) SELECT %[2]s FROM jsonb_populate_recordset(NULL::%[1]s, $1)`, table, list), tables[table])
	}
}

// The cases were recorded by scripts/record-connectors.mts.
func TestDisabledMatchesLobeHub(t *testing.T) {
	s := open(t)
	s.exec(t, `INSERT INTO users (id) VALUES ('me'), ('peer')`)
	tables := []string{"workspaces", "agents", "topics", "topic_shares", "user_connectors", "user_connector_tools"}
	cases, n, disabled := recorded(t, "CONNECTOR_CASES", "testdata/connectors.jsonl.gz"), 0, 0
	for ; cases.More(); n++ {
		var c struct {
			Identifier, Permission string
			Scope                  json.RawMessage
			Tables                 map[string][]map[string]any
		}
		check(t, cases.Decode(&c))
		// The personal ones count for every case.
		s.exec(t, `DELETE FROM user_connectors`)
		s.fill(t, tables, c.Tables)
		scope := &loopv1.TurnScope{}
		check(t, protojson.Unmarshal(c.Scope, scope))
		got, err := s.Disabled(t.Context(), scope, c.Identifier, "runCommand")
		check(t, err)
		if got != (c.Permission == "disabled") {
			t.Fatalf("case %d: the permission is %q, got disabled = %v\n%s", n, c.Permission, got, js(c))
		}
		if got {
			disabled++
		}
	}
	if n < 200 || disabled < n/10 {
		t.Fatalf("%d of %d cases are disabled", disabled, n)
	}
}

func js(value any) string {
	text, _ := json.Marshal(value)
	return string(text)
}

func TestAVisitorNeedsTheDeviceGrant(t *testing.T) {
	s := open(t)
	s.exec(t, `INSERT INTO users (id) VALUES ('me')`)
	s.exec(t, `INSERT INTO devices (user_id, device_id, identity_source) VALUES ('me', 'd', 'machine-id')`)
	for _, may := range []bool{true, false} {
		scope := &loopv1.TurnScope{UserId: "me", Visitor: &loopv1.Visitor{UserId: "visitor", CanUseDevice: may}}
		if _, found, err := s.Device(t.Context(), scope, "d"); err != nil || found != may {
			t.Fatalf("found = %v, %v, want %v", found, err, may)
		}
	}
}
