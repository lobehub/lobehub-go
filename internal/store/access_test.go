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
	path := os.Getenv("ACCESS_CASES")
	if path == "" {
		path = "testdata/access.jsonl.gz"
	}
	file, err := os.Open(path)
	check(t, err)
	defer file.Close()
	unzipped, err := gzip.NewReader(file)
	check(t, err)
	s.exec(t, `INSERT INTO users (id) VALUES ('me'), ('peer'), ('visitor')`)
	s.exec(t, `INSERT INTO rbac_permissions (id, code, name, category, is_active) SELECT c, c, c, 'c', c <> 'ai_model:invoke:owner' FROM unnest(ARRAY[
		'ai_model:invoke:all', 'ai_model:invoke:owner', 'agent:update:all', 'agent:update:owner', 'agent:read:all']) c`)
	tables := []string{
		"workspaces", "workspace_members", "agents", "chat_groups", "chat_groups_agents", "topics", "threads", "agent_shares",
		"resource_permissions", "rbac_roles", "rbac_role_permissions", "rbac_user_roles", "devices",
	}
	cases, n, passed := json.NewDecoder(unzipped), 0, 0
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
		for _, table := range tables {
			if len(c.Tables[table]) == 0 {
				continue
			}
			var columns []string
			for name := range c.Tables[table][0] {
				columns = append(columns, `"`+name+`"`)
			}
			list := strings.Join(columns, ", ")
			s.exec(t, fmt.Sprintf(`INSERT INTO %s (%s) SELECT %[2]s FROM jsonb_populate_recordset(NULL::%[1]s, $1)`, table, list), c.Tables[table])
		}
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
