package node

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	loopv1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/trace/s3test"
)

// The finished trace of a turn is in the bucket of LobeHub, at the path that
// the database names, also when the worker leaves right after the turn.
func TestTheTraceOfATurn(t *testing.T) {
	l := newLobehub(t)
	recordings, finished := s3test.New(t, "recordings"), s3test.New(t, "files")
	finished.R2 = true
	env, rest := map[string]string{}, l.config.Env
	for prefix, bucket := range map[string]*s3test.Server{"LOOP_TRACE_S3_": recordings, "LOOP_TRACE_R2_": finished} {
		env[prefix+"ENDPOINT"], env[prefix+"REGION"], env[prefix+"BUCKET"], env[prefix+"ENABLE_PATH_STYLE"] = bucket.URL, "auto", bucket.Bucket, "true"
		env[prefix+"ACCESS_KEY_ID"], env[prefix+"SECRET_ACCESS_KEY"] = "id", "key"
	}
	l.config.Env = func(name string) (string, bool) {
		if value, set := env[name]; set {
			return value, true
		}
		return rest(name)
	}
	l.provider = func(w http.ResponseWriter, _ *http.Request) {
		send(w, `"delta":{"content":"Hello."}`, `"delta":{},"finish_reason":"stop"`)
		finish(w)
	}
	w := l.worker()
	request := l.request()
	turn := sha256.Sum256([]byte("op_go_1"))
	request.Trace = &loopv1.TracePolicy{Record: true, Prefix: "agent-traces/v1/" + strings.Repeat("a", 64) + "/" + hex.EncodeToString(turn[:]) + "/"}
	_, err := w.client.Start(t.Context(), connect.NewRequest(request))
	ok(t, err)
	l.finished()

	attach := func(events string) error {
		_, err := w.client.AttachTrace(t.Context(), connect.NewRequest(&loopv1.AttachTraceRequest{TurnId: "op_go_1", EventId: "e", ResultJson: events}))
		return err
	}
	ok(t, attach(`[{"type":"signal"}]`))
	for _, wrong := range []string{`{}`, `[1]`, `[{"type":"another"}]`} {
		if err := attach(wrong); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", wrong, err)
		}
	}
	path := l.read(`SELECT trace_s3_key FROM agent_operations`)
	for end := time.Now().Add(15 * time.Second); len(finished.Keys(path)) == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("nothing at %q, but %q", path, finished.Keys(""))
		}
	}
	w.Drain()
	select {
	case <-w.done:
	case <-time.After(15 * time.Second):
		t.Fatal("the worker did not leave")
	}
	if len(recordings.Keys(request.Trace.Prefix)) == 0 {
		t.Fatal(recordings.Keys(""))
	}
}

func TestATraceNeedsBothBuckets(t *testing.T) {
	l := newLobehub(t)
	l.config.Env = func(name string) (string, bool) { return "x", name == "LOOP_TRACE_S3_BUCKET" }
	if _, err := New(l.config); err == nil {
		t.Fatal("half a configuration was accepted")
	}
}
