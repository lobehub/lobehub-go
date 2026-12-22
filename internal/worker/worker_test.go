package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/golang-jwt/jwt/v5"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/gateway"
)

type hostStub struct {
	rpc.UnimplementedTurnServiceHandler
	rpc.UnimplementedAdapterServiceHandler
	t           *testing.T
	token       string
	attempts    atomic.Int32
	mu          sync.Mutex
	commit      *v1.CommitRequest
	deliveries  int
	loseAck     bool
	badFrame    bool
	waitForStop chan struct{}
}

func (h *hostStub) Acquire(_ context.Context, r *connect.Request[v1.AcquireRequest]) (*connect.Response[v1.AcquireResponse], error) {
	if r.Msg.GetWorkerStartedAtMs() <= 0 || r.Msg.GetWorkerStartedAtMs() > time.Now().UnixMilli() {
		h.t.Error("missing or invalid execution timestamp")
	}
	if r.Header().Get("Authorization") != "Bearer "+h.token || r.Msg.WorkerId == "" || r.Msg.ClaimId == "" {
		h.t.Error("missing host auth/identity")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return connect.NewResponse(&v1.AcquireResponse{
		TurnId: r.Msg.TurnId, OperationId: "op1", UserId: "owner", AgentId: "agent", TopicId: "topic", UserMessageId: "u", AssistantMessageId: "a",
		Epoch: 5, HistoryRev: 2, AcceptedSeq: 1, Model: "model", Provider: "provider", SystemRole: "system", Messages: []*v1.ModelMessage{{Role: "user", Content: "question"}}, Settled: h.commit != nil,
	}), nil
}
func (h *hostStub) StreamModel(ctx context.Context, r *connect.Request[v1.StreamModelRequest], stream *connect.ServerStream[v1.StreamModelResponse]) error {
	if r.Header().Get("Authorization") != "Bearer "+h.token || r.Msg.Epoch != 5 || len(r.Msg.Messages) != 1 || r.Msg.Messages[0].Content != "question" || r.Msg.SystemRole != "system" {
		h.t.Error("incorrect model dispatch")
	}
	h.attempts.Add(1)
	if h.waitForStop != nil {
		close(h.waitForStop)
		<-ctx.Done()
		return ctx.Err()
	}
	for i, part := range []string{"hi", strings.Repeat("。", 7000), "!"} {
		seq := uint64(i + 1)
		if i == 1 && h.badFrame {
			seq++
		}
		if err := stream.Send(&v1.StreamModelResponse{Seq: seq, AttemptId: r.Msg.AttemptId, TextDelta: part, ReasoningDelta: "hidden"}); err != nil {
			return err
		}
	}
	return stream.Send(&v1.StreamModelResponse{Seq: 4, AttemptId: r.Msg.AttemptId, FinishReason: "stop", Complete: true, Usage: &v1.TokenUsage{TotalTokens: proto.Uint64(101)}})
}
func (h *hostStub) Commit(_ context.Context, r *connect.Request[v1.CommitRequest]) (*connect.Response[v1.CommitResponse], error) {
	if r.Header().Get("Authorization") != "Bearer "+h.token {
		h.t.Error("missing commit auth")
	}
	wire, err := proto.Marshal(r.Msg.GetResult())
	digest := sha256.Sum256(wire)
	if err != nil || !bytes.Equal(r.Msg.Digest, digest[:]) || r.Msg.Epoch != 5 || r.Msg.SeenSeq != 1 || r.Msg.HistoryRev != 2 {
		h.t.Error("invalid commit")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.commit != nil && !proto.Equal(h.commit, r.Msg) {
		h.t.Error("changed payload after lost ack")
	}
	h.commit = r.Msg
	h.deliveries++
	if h.loseAck && h.deliveries == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost ack"))
	}
	return connect.NewResponse(&v1.CommitResponse{FinalEventId: "final", CommittedRevision: 3}), nil
}

func fixture(t *testing.T) (*hostStub, Config, string) {
	t.Helper()
	h := &hostStub{t: t, token: strings.Repeat("a", 32)}
	mux := http.NewServeMux()
	mux.Handle(rpc.NewTurnServiceHandler(h))
	mux.Handle(rpc.NewAdapterServiceHandler(h))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	secret := strings.Repeat("b", 32)
	cfg := Config{Path: filepath.Join(t.TempDir(), "dispatch.db"), HostURL: server.URL, AdapterURL: server.URL, ServiceToken: h.token, GatewayToken: strings.Repeat("c", 32)}
	gw, err := gateway.New(gateway.Config{JWTSecret: secret, ServiceToken: cfg.GatewayToken})
	if err != nil {
		t.Fatal(err)
	}
	edge := httptest.NewServer(gw)
	t.Cleanup(func() { _ = gw.Close(); edge.Close() })
	cfg.GatewayURL = edge.URL
	return h, cfg, secret
}

func start(t *testing.T, cfg Config) (*Service, rpc.DispatchServiceClient) {
	t.Helper()
	svc, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(svc.Handler())
	t.Cleanup(func() {
		ts.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := svc.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return svc, rpc.NewDispatchServiceClient(ts.Client(), ts.URL)
}

func subscribe(t *testing.T, ctx context.Context, cfg Config, key string) *websocket.Conn {
	t.Helper()
	now := time.Now()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Issuer: "urn:lobehub:loop", Audience: jwt.ClaimStrings{"urn:lobehub:loop:gateway"}, Subject: "owner",
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Minute)),
	}).SignedString([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	conn, _, err := websocket.Dial(ctx, cfg.GatewayURL+"/v2/ws?clientId=client&token="+token, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	conn.SetReadLimit(2 << 20)
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "subscribe", "operationId": "op1"}); err != nil {
		t.Fatal(err)
	}
	return conn
}

func wake() *v1.WakeRequest {
	return &v1.WakeRequest{TurnId: "turn", EventId: "wake", Generation: 1, AcceptedSeq: 1, Kind: "start"}
}

func TestDispatchToBrowser(t *testing.T) {
	for _, tc := range []struct {
		name              string
		badFrame, loseAck bool
	}{{"lost commit response", false, true}, {"skipped frame", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			h, cfg, key := fixture(t)
			h.loseAck, h.badFrame = tc.loseAck, tc.badFrame
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			conn := subscribe(t, ctx, cfg, key)
			_, client := start(t, cfg)
			if _, err := client.Wake(ctx, request(wake(), "wrong")); err == nil {
				t.Fatal("unauthorized wake")
			}
			bad := wake()
			bad.Generation = 0
			if _, err := client.Wake(ctx, request(bad, cfg.ServiceToken)); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatal(err)
			}
			var callers sync.WaitGroup
			for range 8 {
				callers.Go(func() {
					res, err := client.Wake(ctx, request(wake(), cfg.ServiceToken))
					if err != nil || res.Msg.AcceptedSeq != 1 {
						t.Errorf("wake: %v", err)
					}
				})
			}
			callers.Wait()
			var body strings.Builder
			var events []string
			for {
				var f struct {
					Type  string
					Event struct {
						Type string
						Data struct {
							Content, Reason, AttemptID string
							TextOffset                 *int
						}
					}
				}
				if err := wsjson.Read(ctx, conn, &f); err != nil {
					t.Fatalf("after %v: %v", events, err)
				}
				if f.Type == "session_complete" {
					break
				}
				if f.Type != "agent_event" {
					continue
				}
				events = append(events, f.Event.Type)
				if strings.HasPrefix(f.Event.Type, "stream_") && f.Event.Data.AttemptID == "" {
					t.Fatalf("missing attempt for %s", f.Event.Type)
				}
				if f.Event.Type == "stream_chunk" && (f.Event.Data.TextOffset == nil || *f.Event.Data.TextOffset != body.Len()) {
					t.Fatalf("expected UTF-8 offset %d", body.Len())
				}
				body.WriteString(f.Event.Data.Content)
				if f.Event.Type == "agent_runtime_end" {
					h.mu.Lock()
					if h.commit == nil || h.loseAck && h.deliveries != 2 {
						t.Error("terminal arrived before commit was acknowledged")
					}
					h.mu.Unlock()
				}
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if h.attempts.Load() != 1 || h.commit == nil {
				t.Fatalf("attempt count %d or missing commit", h.attempts.Load())
			}
			result := h.commit.GetResult()
			if len(events) < 4 || events[0] != "stream_start" || events[len(events)-2] != "stream_end" || events[len(events)-1] != "agent_runtime_end" {
				t.Fatal(events)
			}
			if tc.badFrame {
				if result.ErrorMessage == "" || result.OutputText != "hi" {
					t.Fatal("accepted out-of-order model output")
				}
			} else if result.ErrorMessage != "" || result.OutputText != "hi"+strings.Repeat("。", 7000)+"!" || result.Usage.GetTotalTokens() != 101 || body.String() != result.OutputText {
				t.Fatal("output or usage mismatch")
			}
		})
	}
}

func TestCrashWindows(t *testing.T) {
	for _, p := range []phase{claim, dispatched, committing} {
		t.Run(string(p), func(t *testing.T) {
			h, cfg, key := fixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			conn := subscribe(t, ctx, cfg, key)
			store, err := openJournal(cfg.Path, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err = store.enqueue(wake()); err != nil {
				t.Fatal(err)
			}
			if err = store.enqueue(wake()); err != nil {
				t.Fatal(err)
			}
			other := wake()
			other.TurnId = "other"
			if !errors.Is(store.enqueue(other), errFull) {
				t.Fatal("missing backpressure")
			}
			j, err := store.next(nil)
			if err != nil {
				t.Fatal(err)
			}
			if p != claim {
				j.Operation = "op1"
				j.User = "owner"
				j.Epoch = 5
				j.Revision = 2
				j.Attempt = "attempt"
				j.Phase = dispatched
				if err = store.update(j, 0); err != nil {
					t.Fatal(err)
				}
				if p == committing {
					s := &Service{store: store}
					if err = s.prepareCommit(j, &v1.ModelResult{AttemptId: j.Attempt, OutputText: "already produced"}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err = store.db.Close(); err != nil {
				t.Fatal(err)
			}
			svc, _ := start(t, cfg)
			if svc.store.workerID != store.workerID {
				t.Fatal("worker identity changed")
			}
			for {
				var f struct{ Type string }
				if err = wsjson.Read(ctx, conn, &f); err != nil {
					t.Fatal(err)
				}
				if f.Type == "session_complete" {
					break
				}
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if (p == claim && h.attempts.Load() != 1) || (p != claim && h.attempts.Load() != 0) {
				t.Fatal("unexpected model invocation")
			}
			if h.commit == nil {
				t.Fatal("no settlement")
			}
			if p == dispatched && h.commit.GetResult().FinishReason != "interrupted" {
				t.Fatal("lost attempt looked successful")
			}
			if p == committing && h.commit.GetResult().OutputText != "already produced" {
				t.Fatal("lost output")
			}
		})
	}
}

// Recreate the disk and gateway state at the instant a worker stops after
// start was accepted but before it could dispatch the model.
func TestReplayAcknowledgedStart(t *testing.T) {
	h, cfg, key := fixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	browser := subscribe(t, ctx, cfg, key)
	db, err := openJournal(cfg.Path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.enqueue(wake()); err != nil {
		t.Fatal(err)
	}
	j, err := db.next(nil)
	if err != nil {
		t.Fatal(err)
	}
	j.EventTime = 123456
	j.Operation, j.User, j.Agent, j.Topic, j.Epoch = "op1", "owner", "agent", "topic", 5
	if err = db.update(j, 0); err != nil {
		t.Fatal(err)
	}
	if err = db.db.Close(); err != nil {
		t.Fatal(err)
	}
	stub := Service{cfg: cfg}
	p, err := stub.open(ctx, j)
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]any{"attemptId": "attempt-" + j.ClaimID, "assistantMessage": map[string]any{"id": "a", "role": "assistant", "parentId": "u", "model": "model", "provider": "provider", "createdAt": j.EventTime}}
	if err = p.Publish(ctx, "attempt-"+j.ClaimID+"-start", event(j, "stream_start", data, j.EventTime)); err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	start(t, cfg)
	starts := 0
	for {
		var msg struct {
			Type  string
			Event struct{ Type string }
		}
		if err = wsjson.Read(ctx, browser, &msg); err != nil {
			t.Fatal(err)
		}
		if msg.Event.Type == "stream_start" {
			starts++
		}
		if msg.Type == "session_complete" {
			break
		}
	}
	if starts != 1 || h.attempts.Load() != 1 {
		t.Fatalf("%d starts, %d attempts", starts, h.attempts.Load())
	}
}

func TestRejectedOperationFreesCapacity(t *testing.T) {
	for _, code := range []connect.Code{connect.CodeInvalidArgument, connect.CodeAlreadyExists, connect.CodeNotFound, connect.CodeFailedPrecondition, connect.CodePermissionDenied} {
		if !definitive(code) {
			t.Errorf("permanent rejection %s must not retry", code)
		}
	}
	for _, code := range []connect.Code{connect.CodeUnavailable, connect.CodeAborted, connect.CodeDeadlineExceeded, connect.CodeResourceExhausted} {
		if definitive(code) {
			t.Errorf("transient failure %s dropped", code)
		}
	}
	store, err := openJournal(filepath.Join(t.TempDir(), "dispatch.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err = store.enqueue(wake()); err != nil {
		t.Fatal(err)
	}
	j, err := store.next(nil)
	if err != nil {
		t.Fatal(err)
	}
	j.Commit = []byte("sensitive")
	if err = store.remove(j, "failed_precondition"); err != nil {
		t.Fatal(err)
	}
	if err = store.db.View(func(tx *bolt.Tx) error {
		_, raw := tx.Bucket(rejected).Cursor().First()
		if !bytes.Contains(raw, []byte("failed_precondition")) || bytes.Contains(raw, []byte("sensitive")) {
			t.Fatal("invalid rejection evidence")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	pending := wake()
	pending.TurnId = "next"
	if err = store.enqueue(pending); err != nil {
		t.Fatalf("didn't free capacity: %v", err)
	}
}
