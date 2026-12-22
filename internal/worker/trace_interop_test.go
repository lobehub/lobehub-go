package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Optional cross-repository test. Only synthetic, short-lived objects are
// exported, and the output directory must not contain a prior test case.
func TestTracePublicationFixtures(t *testing.T) {
	dir := os.Getenv("LOOP_PROFILE_BATCH_DIR")
	if dir == "" {
		t.Skip("set LOOP_PROFILE_BATCH_DIR to a private empty directory")
	}
	for _, n := range []int{3, 129, 816} {
		a, u := manifestFixture()
		u.Operation = fmt.Sprintf("op_go_wire_%d", n)
		u.Root = traceRoot("", "test-user", u.Operation)
		u.Summary = bytes.ReplaceAll(u.Summary, []byte("op-compat"), []byte(u.Operation))
		head := writeContextFixture(t, a, u, n)
		if head.ExportKey != u.Root+"snapshot.json.zst" {
			t.Fatal("first export missing")
		}
		if n > 3 {
			u.Previous = head
			u.Signals = json.RawMessage(`[{"type":"loop.signal.unknown","data":{},"timestamp":1000}]`)
			u.Seal = fixtureSeal(u, uint64(n))
			head = writeFixture(t, a, u)
		}
		path := filepath.Join(dir, fmt.Sprint(n))
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		archive := filepath.Join(path, "archive")
		if err := os.Mkdir(archive, 0700); err != nil {
			t.Fatal(err)
		}
		for key, data := range a.objects {
			if !strings.HasPrefix(key, u.Root) || traceObjectLimit(key) == 0 {
				t.Fatal("unexpected fixture key")
			}
			if err := os.WriteFile(filepath.Join(archive, filepath.Base(key)), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		owner, err := json.Marshal(map[string]any{
			"operationId": u.Operation, "userId": "test-user", "deploymentId": u.Deployment,
			"prefix": u.Root, "key": head.ExportKey, "head": map[string]any{
				"format": 2, "covered": head.CoveredSeq, "received": head.AcceptedSeq,
				"expected": head.ExpectedSeq, "revision": head.Revision, "ref": head.Ref,
				"state": head.State, "expiresAt": head.ExpiresAtMs,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(archive, "owner.json"), owner, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
