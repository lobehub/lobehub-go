package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/klauspost/compress/zstd"
)

func storageFixture(endpoint string) Config {
	return Config{TraceS3: TraceS3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: "loop-traces", AccessKeyID: "test-key-id", SecretAccessKey: "fake-for-local-test", EnablePathStyle: "true"}}
}

func testStoragePrefix() string {
	return "agent-traces/v1/" + strings.Repeat("a", 64) + "/" + strings.Repeat("b", 64) + "/"
}

func storageBytes(t *testing.T, text string) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	return enc.EncodeAll([]byte(text), nil)
}

func TestTraceStorageConfiguration(t *testing.T) {
	if a, err := openTraceArchive(Config{}); a != nil || err != nil {
		t.Fatal("empty S3 config should disable recording")
	}
	ok := storageFixture("https://objects.local.example")
	if a, err := openTraceArchive(ok); a == nil || err != nil {
		t.Fatal("full config rejected", err)
	}
	for _, mutate := range []func(*TraceS3Config){
		func(c *TraceS3Config) { c.Endpoint = "http://objects.local.example" },
		func(c *TraceS3Config) { c.Endpoint = "https://name:password@objects.example" },
		func(c *TraceS3Config) { c.Endpoint = "https://objects.example?signature=secret" },
		func(c *TraceS3Config) { c.Endpoint = "https://objects.example/../x" },
		func(c *TraceS3Config) { c.Bucket = "other/../loop" },
		func(c *TraceS3Config) { c.Bucket = "arn:aws:s3:us-east-1:other" },
		func(c *TraceS3Config) { c.Region = "" },
		func(c *TraceS3Config) { c.AccessKeyID = "" },
		func(c *TraceS3Config) { c.SecretAccessKey = "" },
		func(c *TraceS3Config) { c.EnablePathStyle = "unknown" },
		func(c *TraceS3Config) { *c = TraceS3Config{EnablePathStyle: "false"} },
	} {
		bad := ok
		mutate(&bad.TraceS3)
		if a, err := openTraceArchive(bad); a != nil || !errors.Is(err, errTraceConfig) {
			t.Fatal("partial or unsafe S3 config admitted")
		}
	}
}

func TestTraceStorageScope(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(400) }))
	defer srv.Close()
	a, err := openTraceArchive(storageFixture(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	p := testStoragePrefix()
	body := storageBytes(t, "{}")
	for _, k := range []string{"", "unrelated", "agent-traces/v1/", p + "../index.zst", p + "%2f.json.zst", p + "other/path.zst", p + "../", p + "export.json", p + "file.zst\n", strings.ToUpper(p) + "file.zst", p + "..x.zst", p + strings.Repeat("a", 1024) + ".zst"} {
		if err = a.Delete(ctx, k); !errors.Is(err, errTraceObjectInvalid) {
			t.Fatal("unsafe prefix accepted")
		}
		if _, err = a.Get(ctx, k); !errors.Is(err, errTraceObjectInvalid) {
			t.Fatal("unsafe read accepted")
		}
		if err = a.Put(ctx, k, body); !errors.Is(err, errTraceObjectInvalid) {
			t.Fatal("unsafe put accepted")
		}
	}
	if err = a.Put(ctx, p+"file.zst", []byte("{}")); !errors.Is(err, errTraceObjectInvalid) {
		t.Fatal("uncompressed trace")
	}
	huge := make([]byte, (8<<20)+(64<<10)+1)
	copy(huge, body)
	if err = a.Put(ctx, p+"file.zst", huge); !errors.Is(err, errTraceObjectInvalid) {
		t.Fatal("oversized part admitted")
	}
	if traceObjectLimit(p+"snapshot.json.zst") != (65<<20) || traceObjectLimit(p+"snapshot-123.json.zst") != (65<<20) || traceObjectLimit(p+"other.json.zst") != (8<<20)+(64<<10) {
		t.Fatal("wrong limits")
	}
	if calls.Load() != 0 {
		t.Fatal("invalid key reached storage")
	}
}

func TestTraceStorageImmutable(t *testing.T) {
	ctx := t.Context()
	key := testStoragePrefix() + "segment-1.zst"
	body := storageBytes(t, `{"sample":true}`)
	sum := sha256.Sum256(body)
	h := hex.EncodeToString(sum[:])
	var puts, reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/loop-traces/"+key || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("unexpected S3 request")
		}
		switch r.Method {
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			digest := sha256.Sum256(data)
			if err != nil || r.Header.Get("If-None-Match") != "*" || r.Header.Get("X-Amz-Meta-Sha256") != hex.EncodeToString(digest[:]) || r.Header.Get("X-Amz-Checksum-Sha256") != base64.StdEncoding.EncodeToString(digest[:]) || r.Header.Get("Content-Type") != "application/zstd" {
				t.Error("missing digest or immutability guard")
			}
			switch puts.Add(1) {
			case 1: // No echoed checksum. Verify the object before acknowledgement.
				w.WriteHeader(200)
			case 2, 3:
				w.WriteHeader(http.StatusPreconditionFailed)
			case 4:
				w.Header().Set("X-Amz-Checksum-Sha256", "wrong")
				w.WriteHeader(200)
			}
		case http.MethodGet:
			w.Header().Set("X-Amz-Meta-Sha256", h)
			if reads.Add(1) == 4 {
				w.Write(append(bytes.Clone(body), 0))
				return
			}
			w.Write(body)
		default:
			t.Error("unexpected S3 operation")
		}
	}))
	defer srv.Close()
	a, err := openTraceArchive(storageFixture(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Put(ctx, key, body); err != nil {
		t.Fatal(err)
	}
	if err = a.Put(ctx, key, body); err != nil {
		t.Fatal("retry failed", err)
	}
	if err = a.Put(ctx, key, storageBytes(t, "another record")); !errors.Is(err, errTraceObjectConflict) {
		t.Fatal("overwrote immutable object", err)
	}
	if err = a.Put(ctx, key, body); !errors.Is(err, errTraceObjectCorrupt) {
		t.Fatal("untrusted checksum accepted", err)
	}
	if b, err := a.Get(ctx, key); !errors.Is(err, errTraceObjectCorrupt) || b != nil {
		t.Fatal("modified object exposed")
	}
}

func TestTraceStorageUnsupportedChecksum(t *testing.T) {
	for _, test := range []struct {
		code, message string
		fallback      bool
	}{
		{"NotImplemented", "x-amz-checksum-sha256 is not implemented", true},
		{"InvalidArgument", "checksum is not supported", true},
		{"NotImplemented", "unsupported conditional write", false},
		{"BadDigest", "checksum did not match", false},
	} {
		t.Run(test.code, func(t *testing.T) {
			body := storageBytes(t, "needs verification")
			want := fingerprint(body)
			var writes, reads atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					reads.Add(1)
					w.Header().Set("X-Amz-Meta-Sha256", want)
					w.Write(body)
					return
				}
				b, err := io.ReadAll(r.Body)
				if err != nil || !bytes.Equal(body, b) || r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "*" || r.Header.Get("X-Amz-Meta-Sha256") != want {
					t.Error("unconditional or altered write")
				}
				if writes.Add(1) == 1 {
					if r.Header.Get("X-Amz-Checksum-Sha256") == "" {
						t.Error("missing checksum")
					}
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", test.code, test.message)
					return
				}
				if r.Header.Get("X-Amz-Checksum-Sha256") != "" {
					t.Error("resent unsupported SHA256")
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()
			archive, err := openTraceArchive(storageFixture(srv.URL))
			if err != nil {
				t.Fatal(err)
			}
			err = archive.Put(t.Context(), testStoragePrefix()+"segment.zst", body)
			if test.fallback {
				if err != nil || writes.Load() != 2 || reads.Load() != 1 {
					t.Fatal("fallback did not verify bytes", err, writes.Load(), reads.Load())
				}
			} else if err == nil || writes.Load() != 1 || reads.Load() != 0 {
				t.Fatal("unexpected checksum fallback")
			}
		})
	}
}

func TestTraceStorageDeletePagination(t *testing.T) {
	p := testStoragePrefix()
	for _, mode := range []string{"valid", "other-scope", "partial", "repeated-token"} {
		t.Run(mode, func(t *testing.T) {
			var lists, deletes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				switch r.Method {
				case http.MethodGet:
					i := lists.Add(1)
					if r.URL.Query().Get("prefix") != p || i == 2 && r.URL.Query().Get("continuation-token") != "abc123" || i > 2 {
						t.Error("unexpected list cursor")
						w.WriteHeader(400)
						return
					}
					key := fmt.Sprintf("%s%d.zst", p, i)
					if mode == "other-scope" {
						key = strings.Replace(key, strings.Repeat("a", 64), strings.Repeat("1", 64), 1)
					}
					fmt.Fprintf(w, "<ListBucketResult><Contents><Key>%s</Key></Contents><IsTruncated>%t</IsTruncated><NextContinuationToken>abc123</NextContinuationToken></ListBucketResult>", key, i == 1 || mode == "repeated-token")
				case http.MethodPost:
					var payload struct {
						Objects []struct{ Key string } `xml:"Object"`
					}
					i := deletes.Add(1)
					if xml.NewDecoder(r.Body).Decode(&payload) != nil || len(payload.Objects) != 1 || payload.Objects[0].Key != fmt.Sprintf("%s%d.zst", p, i) {
						t.Error("unexpected delete request")
					}
					if mode == "partial" {
						fmt.Fprint(w, "<DeleteResult><Error><Code>Denied</Code></Error></DeleteResult>")
					} else {
						fmt.Fprint(w, "<DeleteResult/>")
					}
				default:
					t.Error("unexpected operation")
				}
			}))
			defer srv.Close()
			a, err := openTraceArchive(storageFixture(srv.URL))
			if err != nil {
				t.Fatal(err)
			}
			err = a.Delete(t.Context(), p)
			if (mode == "valid") != (err == nil) || mode == "valid" && (lists.Load() != 2 || deletes.Load() != 2) || mode == "other-scope" && deletes.Load() != 0 {
				t.Fatal("unsafe page accepted or valid objects retained", err)
			}
		})
	}
}

func TestTraceStorageRedactsErrors(t *testing.T) {
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Store(true) }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Redirect(w, r, target.URL, 307)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, "<Error><Code>Denied</Code><Message>fake-secret</Message></Error>")
	}))
	defer srv.Close()
	a, err := openTraceArchive(storageFixture(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	key := testStoragePrefix() + "step.zst"
	if err = a.Put(t.Context(), key, storageBytes(t, "{}")); err != errTraceObjectUnavailable {
		t.Error("returned provider-controlled error")
	}
	if _, err = a.Get(t.Context(), key); err != errTraceObjectUnavailable || leaked.Load() {
		t.Error("followed a storage redirect")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = a.Get(ctx, key); !errors.Is(err, context.Canceled) {
		t.Error("storage ignored cancellation")
	}
}

// Optional smoke test against a disposable local S3 implementation. Create
// a fresh random bucket and never delete a bucket we did not create.
func localTraceStorage(t *testing.T, prefixes ...string) (*traceS3, TraceS3Config) {
	t.Helper()
	endpoint := os.Getenv("LOOP_TEST_TRACE_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOOP_TEST_TRACE_S3_ENDPOINT for a disposable local S3 test")
	}
	u, err := url.Parse(endpoint)
	if err != nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		t.Fatal("local test requires loopback")
	}
	cfg := storageFixture(endpoint)
	cfg.TraceS3.AccessKeyID = os.Getenv("LOOP_TEST_TRACE_S3_ACCESS_KEY_ID")
	cfg.TraceS3.SecretAccessKey = os.Getenv("LOOP_TEST_TRACE_S3_SECRET_ACCESS_KEY")
	cfg.TraceS3.Bucket = "loop-test-" + fingerprint([]byte(newID()))[:24]
	a, err := openTraceArchive(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := a.(*traceS3)
	ctx := t.Context()
	if _, err = s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: s.bucket}); err != nil {
		t.Fatal("unable to create isolated test bucket")
	}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, prefix := range prefixes {
			_ = a.Delete(clean, prefix)
		}
		if _, err := s.client.DeleteBucket(clean, &s3.DeleteBucketInput{Bucket: s.bucket}); err != nil {
			t.Error("test bucket cleanup failed")
		}
	})
	return s, cfg.TraceS3
}
func TestTraceStorageLocalS3(t *testing.T) {
	prefix := testStoragePrefix()
	_, update := manifestFixture()
	a, _ := localTraceStorage(t, prefix, update.Root)
	var err error
	ctx := t.Context()
	start := time.Now()
	p := writeContextFixture(t, a, update, 816)
	if p.State != "ready" || p.CoveredSeq != 816 || p.ExportKey == "" {
		t.Fatal("failed to export 816-step fixture")
	}
	t.Logf("S3 steps=816 revisions=%d elapsed=%v", p.Revision, time.Since(start))
	name := prefix + "snapshot-1.json.zst"
	original := storageBytes(t, "immutable")
	for range 2 {
		if err = a.Put(ctx, name, original); err != nil {
			t.Fatal("put or retry", err)
		}
	}
	if err = a.Put(ctx, name, storageBytes(t, "different")); !errors.Is(err, errTraceObjectConflict) {
		t.Fatal("conflicting put accepted", err)
	}
	read, err := a.Get(ctx, name)
	if err != nil || !bytes.Equal(read, original) {
		t.Fatal("failed to round-trip trace", err)
	}
	if err = a.Delete(ctx, prefix); err != nil {
		t.Fatal("unable to remove trace", err)
	}
	if _, err = a.Get(ctx, name); err == nil {
		t.Fatal("deleted trace is still readable")
	}
}
