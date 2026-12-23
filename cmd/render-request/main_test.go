package main

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type captured struct{ path, body, key, agent string }

func captureService(t *testing.T, status int) (*httptest.Server, string, func() []captured) {
	var mu sync.Mutex
	var seen []captured
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, captured{r.URL.RequestURI(), string(body), r.Header.Get("X-Api-Key"), r.Header.Get("User-Agent")})
		mu.Unlock()
		w.Header().Set("Location", "https://example.com/")
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(ca, block, 0o600); err != nil {
		t.Fatal(err)
	}
	return server, ca, func() []captured { mu.Lock(); defer mu.Unlock(); return seen }
}

const good = `{"v":1,"op":"op_a","seq":4,"step":2,"call":1,"kind":"turn","version":"9.9.9","payload":{"model":"claude-sonnet-5-6","messages":[{"role":"user","content":"hi"}]},"route":{"provider":"lobehub","channelId":"c1","apiType":"anthropic","options":{"baseURL":"https://relay.test/x"}},"env":{"ANTHROPIC_BETA_HEADERS":null,"ANTHROPIC_ENABLE_INLINE_TOOLS":null}}`

func results(t *testing.T, output string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(output) {
		var result map[string]any
		if err := json.Unmarshal([]byte(line), &result); err != nil {
			t.Fatal(err)
		}
		out = append(out, result)
	}
	return out
}

func TestRefusesToRunWithoutCapture(t *testing.T) {
	var stderr bytes.Buffer
	if code := run(nil, strings.NewReader(good), io.Discard, &stderr); code != 1 || !strings.Contains(stderr.String(), "-capture") {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
}

func TestSendsToTheCaptureServiceOnly(t *testing.T) {
	server, ca, seen := captureService(t, 400)
	var stdout bytes.Buffer
	if code := run([]string{"-capture", server.URL, "-ca", ca}, strings.NewReader(good), &stdout, io.Discard); code != 0 {
		t.Fatalf("exit %d: %s", code, &stdout)
	}
	requests := seen()
	if len(requests) != 1 {
		t.Fatalf("%d requests", len(requests))
	}
	want := captured{
		path:  "/go/op_a.4.1/relay.test/x/v1/messages",
		body:  `{"max_tokens":128000,"messages":[{"content":[{"cache_control":{"type":"ephemeral"},"text":"hi","type":"text"}],"role":"user"}],"model":"claude-sonnet-5-6","thinking":{"type":"adaptive","display":"summarized"},"stream":true}`,
		key:   "offline",
		agent: "lobehub/9.9.9",
	}
	if requests[0] != want {
		t.Fatalf("got  %+v\nwant %+v", requests[0], want)
	}
	result := results(t, stdout.String())[0]
	if sent := result["sent"].(map[string]any); result["status"] != "sent" || sent["url"] != "https://relay.test/x/v1/messages" {
		t.Fatalf("result %v", result)
	}
}

func TestOneBadCallDoesNotStopTheOthers(t *testing.T) {
	server, ca, seen := captureService(t, 400)
	lines := []string{
		good,
		`{broken`,
		strings.Replace(good, `"ANTHROPIC_BETA_HEADERS":null,`, "", 1),
		strings.Replace(good, `"apiType":"anthropic"`, `"apiType":"bedrock"`, 1),
		strings.Replace(good, `"options":{`, `"options":{"apiKey":"sk-real",`, 1),
		strings.Replace(good, `"content":"hi"`, `"content":[{"type":"image_url","image_url":{"url":"https://a.test/i.png"}}]`, 1),
		good,
	}
	var stdout bytes.Buffer
	code := run([]string{"-capture", server.URL, "-ca", ca, "-concurrency", "3"}, strings.NewReader(strings.Join(lines, "\n")), &stdout, io.Discard)
	var statuses []string
	for _, result := range results(t, stdout.String()) {
		statuses = append(statuses, result["status"].(string))
	}
	if got := strings.Join(statuses, " "); code != 1 || got != "sent failed missing unsupported failed missing sent" {
		t.Fatalf("exit %d: %s\n%s", code, got, &stdout)
	}
	if strings.Contains(stdout.String(), "sk-real") || len(seen()) != 2 {
		t.Fatalf("%d requests, output %s", len(seen()), &stdout)
	}
}

func TestExitCodeForMissingInput(t *testing.T) {
	server, ca, _ := captureService(t, 400)
	line := strings.Replace(good, `"version":"9.9.9",`, "", 1)
	args := []string{"-capture", server.URL, "-ca", ca}
	if code := run(args, strings.NewReader(line), io.Discard, io.Discard); code != 2 {
		t.Fatalf("exit %d without a version", code)
	}
	if code := run(append(args, "-lobehub-version", "1.0.0"), strings.NewReader(line), io.Discard, io.Discard); code != 0 {
		t.Fatalf("exit %d with the version flag", code)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	server, ca, seen := captureService(t, 302)
	var stdout bytes.Buffer
	if code := run([]string{"-capture", server.URL, "-ca", ca}, strings.NewReader(good), &stdout, io.Discard); code != 1 || len(seen()) != 1 {
		t.Fatalf("exit %d, %d requests: %s", code, len(seen()), &stdout)
	}
}
