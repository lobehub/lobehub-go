package worker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/redis/go-redis/v9"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
)

func readPublication(t *testing.T, d *diagnostics, op string) *v1.TracePublication {
	t.Helper()
	result, err := d.current(t.Context(), []string{op})
	if err != nil || result[op] == nil {
		t.Fatal("missing publication", err)
	}
	return result[op]
}
func dueNow(t *testing.T, d *diagnostics, op string, index int) {
	t.Helper()
	if err := d.service.store.db.ZAdd(t.Context(), d.keys(op)[index], redis.Z{Member: op}).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestTraceParkMarkerFreezesExactBoundary(t *testing.T) {
	ctx := t.Context()
	tr := localJournal(t)
	a := &recordingStore{testTraceArchive: testTraceArchive{objects: map[string][]byte{}}}
	d := newDiagnostics(tr.Service, a)
	tr.diagnostics = d
	op := tr.j.Turn
	tr.input.Plan.TracePolicy = "full"
	tr.input.Plan.TracePrefix = traceRoot("", tr.j.User, op)
	tr.input.Plan.TraceExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	tr.bindTrace(tr.j, tr.input.Plan)
	capture := func(tr *turn, n int) {
		tr.capture(&v1.TraceStep{Type: "call_llm", IterationNo: uint32(n), AttemptId: newID(), StartMs: 10, EndMs: 11},
			map[string]any{"totalCost": 0, "totalTokens": 1}, map[string]any{})
		if err := tr.checkpoint(running); err != nil {
			t.Fatal(err)
		}
	}
	capture(tr, 1)
	dueNow(t, d, op, 3)
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	first := readPublication(t, d, op)
	if first.CoveredSeq != 1 || first.ExportKey != "" {
		t.Fatal("routine batch exported a snapshot")
	}
	if err := tr.park([]string{"approval"}, time.Now().Add(48*time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	tr.j.Phase = parked
	tr.j.parkSummary = `{"completionReason":"waiting_for_human","startedAt":1,"userId":"user"}`
	if err := tr.store.remove(tr.j, ""); err != nil {
		t.Fatal(err)
	}
	a.fail = true
	if err := d.ship(ctx, op); !errors.Is(err, errTraceObjectUnavailable) {
		t.Fatal("missed storage failure", err)
	}
	next := reopenLocal(t, tr)
	capture(next, 2)
	next.j.Phase = notifying
	next.j.SummaryJSON = `{"completionReason":"done","completedAt":500,"userId":"user"}`
	next.j.Reason = "done"
	if err := next.finalize(); err != nil {
		t.Fatal(err)
	}
	a.fail = false
	dueNow(t, d, op, 3)
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	stage := readPublication(t, d, op)
	if stage.State != "recording" || stage.CoveredSeq != 1 || stage.ExportKey == "" || stage.Revision != 2 {
		t.Fatal("lost marker after retry", stage)
	}
	var partial struct {
		CompletionReason string
		CompletedAt      int64
		Steps            []any
	}
	a.decode(t, stage.ExportKey, &partial)
	if partial.CompletionReason != "waiting_for_human" || partial.CompletedAt != 0 || len(partial.Steps) != 1 {
		t.Fatal("included terminal data in parked revision")
	}
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	final := readPublication(t, d, op)
	if final.State != "ready" || final.CoveredSeq != 2 || final.Revision != 3 || final.ExportKey == stage.ExportKey {
		t.Fatal("lost final publication", final)
	}
	if n := tr.store.db.HGet(ctx, d.keys(op)[2], "bytes").Val(); n != "0" {
		t.Fatal("unreleased marker bytes", n)
	}
}

func TestTracePressureAndQuarantine(t *testing.T) {
	for _, mode := range []string{"quota", "invalid-record", "conflict", "expired-owner"} {
		t.Run(mode, func(t *testing.T) {
			s, a := traceFixture(t)
			ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-pressure"
			k := d.keys(op)
			if mode == "quota" {
				if err := db.HSet(ctx, k[2], "bytes", traceLimit).Err(); err != nil {
					t.Fatal(err)
				}
			}
			stageTraceFixtureUnchecked(t, s, op, 2)
			switch mode {
			case "quota":
				if db.LLen(ctx, k[1]).Val() != 0 || db.HGet(ctx, k[2], "lost").Val() != "2" {
					t.Fatal("quota failed to count dropped steps")
				}
			case "invalid-record":
				if err := db.LSet(ctx, k[1], 0, "invalid").Err(); err != nil {
					t.Fatal(err)
				}
			case "conflict":
				a.fail = true
				if err := d.ship(ctx, op); err == nil {
					t.Fatal("storage outage ignored")
				}
				a.fail = false
				d.archive = &conflictingArchive{traceArchive: a}
				dueNow(t, d, op, 3)
			case "expired-owner":
				raw, err := claimTrace.Run(ctx, db, k, op, "old", traceLease.Milliseconds()).StringSlice()
				if err != nil || len(raw) < 9 {
					t.Fatal("missing lease", err)
				}
				if err = db.HSet(ctx, k[0], "leaseUntil", 0).Err(); err != nil {
					t.Fatal(err)
				}
				ok, err := publishTrace.Run(ctx, db, k, op, "old", []byte("bogus"), "publish", "").Int()
				if err != nil || ok != 0 || db.LLen(ctx, k[1]).Val() != 2 {
					t.Fatal("expired uploader consumed queue")
				}
				dueNow(t, d, op, 3)
			}
			if err := d.ship(ctx, op); err != nil {
				t.Fatal(err)
			}
			p := readPublication(t, d, op)
			if mode == "expired-owner" {
				if p.State != "ready" {
					t.Fatal("replacement failed to recover", p)
				}
				return
			}
			if p.State != "incomplete" || p.ExportKey != "" || p.CoveredSeq != 0 {
				t.Fatal("disputed data marked ready", p)
			}
			if mode != "quota" && (db.LLen(ctx, k[1]).Val() != 2 || db.HGet(ctx, k[0], "blocked").Val() != "1") {
				t.Fatal("lost disputed evidence")
			}
			// Other operations of this partition record on. Only the evidence of
			// a few conflicts stays, in its own allowance.
			if mode != "quota" && (db.HGet(ctx, k[2], "bytes").Val() != "0" || db.HGet(ctx, k[2], "held").Val() == "0") {
				t.Fatal("disputed evidence occupies the shared quota", db.HGetAll(ctx, k[2]).Val())
			}
			if err := d.ship(ctx, op); err != nil || readPublication(t, d, op).Revision != 1 {
				t.Fatal("unbounded retry on disputed evidence")
			}
			if _, err := d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op})); err != nil {
				t.Fatal(err)
			}
			if err := d.ship(ctx, op); err != nil {
				t.Fatal(err)
			}
			if db.LLen(ctx, k[1]).Val() != 0 || len(a.objects) != 0 {
				t.Fatal("retained expired evidence")
			}
			if held := db.HGet(ctx, k[2], "held").Val(); mode != "quota" && held != "0" {
				t.Fatal("leaked the evidence allowance", held)
			}
		})
	}
}

func TestDisputedEvidenceIsBounded(t *testing.T) {
	s, a := traceFixture(t)
	ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-pressure"
	k := d.keys(op)
	const others = 8 << 20
	if err := db.HSet(ctx, k[2], "held", others).Err(); err != nil {
		t.Fatal(err)
	}
	stageTraceFixtureUnchecked(t, s, op, 2)
	d.archive = &conflictingArchive{traceArchive: a}
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if db.LLen(ctx, k[1]).Val() != 0 || db.HGet(ctx, k[2], "bytes").Val() != "0" || db.HGet(ctx, k[2], "held").Val() != strconv.Itoa(others) {
		t.Fatal("disputed evidence is unbounded", db.HGetAll(ctx, k[2]).Val())
	}
	if p := readPublication(t, d, op); p.State != "incomplete" {
		t.Fatal(p)
	}
}

type conflictingArchive struct{ traceArchive }

func (a *conflictingArchive) Put(ctx context.Context, key string, body []byte) error {
	if !strings.Contains(key, "directory-") {
		return errTraceObjectConflict
	}
	return a.traceArchive.Put(ctx, key, body)
}

type blockedArchive struct {
	traceArchive
	started, release chan struct{}
	once             sync.Once
}

func (a *blockedArchive) Put(ctx context.Context, key string, body []byte) error {
	a.once.Do(func() { close(a.started); <-a.release })
	return a.traceArchive.Put(ctx, key, body)
}

func TestTraceRetirementDuringUploadAndLateResweep(t *testing.T) {
	s, a := traceFixture(t)
	d, op, ctx, db := s.diagnostics, "op-retire", t.Context(), s.store.db
	k := d.keys(op)
	stageTraceFixture(t, s, op, 3)
	blocked := &blockedArchive{traceArchive: a, started: make(chan struct{}), release: make(chan struct{})}
	d.archive = blocked
	result := make(chan error, 1)
	go func() { result <- d.ship(ctx, op) }()
	select {
	case <-blocked.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no upload")
	}
	_, err := d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op}))
	close(blocked.release)
	if err != nil {
		t.Fatal(err)
	}
	if err = <-result; !errors.Is(err, errSuperseded) {
		t.Fatal("continued writing after revocation", err)
	}
	if len(a.objects) != 1 {
		t.Fatal("stale Put issued additional writes")
	}
	dueNow(t, d, op, 4)
	if err = d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	tombstone := readPublication(t, d, op)
	if len(a.objects) != 0 || tombstone.State != "revoked" || tombstone.ExportKey != "" || tombstone.Ref != "" {
		t.Fatal("revealed revoked object")
	}
	prefix := traceRoot("", "u", op)
	if err = a.Put(ctx, prefix+"late.zst", []byte("late")); err != nil {
		t.Fatal(err)
	}
	if err = db.HSet(ctx, k[0], "recheckAt", 0).Err(); err != nil {
		t.Fatal(err)
	}
	dueNow(t, d, op, 4)
	if err = d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if len(a.objects) != 0 || db.HExists(ctx, k[0], "root").Val() || db.XLen(ctx, k[5]).Val() != 1 || readPublication(t, d, op).Revision != 1 {
		t.Fatal("late write survived or sweep republished tombstone")
	}
}

func TestTraceCursorAcrossAllPartitions(t *testing.T) {
	s, _ := traceFixture(t)
	ctx, db, d := t.Context(), s.store.db, s.diagnostics
	ids := [durable.Partitions]string{}
	for remaining, n := len(ids), 0; remaining > 0; n++ {
		id := "cursor-" + strconv.Itoa(n)
		p := durable.Partition(id)
		if ids[p] == "" {
			ids[p] = id
			remaining--
		}
	}
	at := time.Now().Add(-time.Second).UnixMicro()
	for p, id := range ids {
		for n := 0; n < 3; n++ {
			item := &v1.TracePublication{OperationId: id, Root: traceRoot("", "u", id), Revision: uint64(n + 1), State: "recording", ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
			body, err := wire.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			key := fmt.Sprintf("%d-%d", at, n)
			if err = db.XAdd(ctx, &redis.XAddArgs{Stream: d.feed(p), ID: key, Values: map[string]any{"body": body}}).Err(); err != nil {
				t.Fatal(err)
			}
			if err = db.HSet(ctx, d.keys(id)[0], "published", body, "cursor", key).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	cursor := ""
	count := 0
	for _, limit := range []uint32{1, 7, 13, 16, 32, 32} {
		reply, err := d.Lookup(ctx, connect.NewRequest(&v1.TraceLookup{Feed: true, Limit: limit, Cursor: cursor}))
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range reply.Msg.Items {
			want := fmt.Sprintf("%d-%d", at, count)
			if item.PublishedAtUs != at || item.Cursor != want || item.OperationId != ids[count%durable.Partitions] || item.Revision != uint64(count/durable.Partitions+1) {
				t.Fatal("skipped or repeated shard event", item.Cursor, want)
			}
			count++
			cursor = item.Cursor
		}
		if reply.Msg.Cursor != cursor {
			t.Fatal("non-contiguous cursor")
		}
	}
	if count != 3*len(ids) {
		t.Fatal("missing shard events", count)
	}
	for _, bad := range []string{"1--1", "0-01", "0-2147483648", "9999999999999999-0", "bad"} {
		if _, err := d.Lookup(ctx, connect.NewRequest(&v1.TraceLookup{Feed: true, Cursor: bad, Limit: 1})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal("bad cursor admitted")
		}
	}
}

func TestTraceRevocationBeforeCapture(t *testing.T) {
	s, a := traceFixture(t)
	ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-early-retire"
	k := d.keys(op)
	// The source disappears while its turn runs, before the first checkpoint.
	if err := db.HSet(ctx, s.store.keys(op)[0], "phase", "running").Err(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op})); err != nil {
			t.Fatal(err)
		}
	}
	stageTraceFixtureUnchecked(t, s, op, 1)
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if db.LLen(ctx, k[1]).Val() != 0 || db.HExists(ctx, k[0], "root").Val() || len(a.objects) != 0 || db.PTTL(ctx, k[0]).Val() <= 0 {
		t.Fatal("revoked source was recorded")
	}
}

func TestTraceExpiryPurgesDisputedRevision(t *testing.T) {
	s, a := traceFixture(t)
	ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-forget"
	k := d.keys(op)
	stageTraceFixture(t, s, op, 65)
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	if len(a.objects) == 0 || db.LLen(ctx, k[1]).Val() != 1 {
		t.Fatal("missing staged data")
	}
	if err := db.HSet(ctx, k[0], "published", "invalid", "expires", time.Now().Add(-time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	dueNow(t, d, op, 4)
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	tomb := readPublication(t, d, op)
	if tomb.State != "expired" || tomb.Revision != 2 || tomb.Root != "" || tomb.ExportKey != "" || db.LLen(ctx, k[1]).Val() != 0 || len(a.objects) != 0 ||
		db.HGet(ctx, k[2], "bytes").Val() != "0" || db.XLen(ctx, k[5]).Val() != 1 {
		t.Fatal("retention depends on a readable manifest")
	}
	// Source cleanup no longer needs a retained event for the old content.
	cursor, err := db.HGet(ctx, k[0], "cursor").Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ZAdd(ctx, k[8], redis.Z{Member: cursor}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.due(ctx, 0); err != nil || db.XLen(ctx, k[5]).Val() != 0 || db.ZCard(ctx, k[8]).Val() != 0 {
		t.Fatal("retained feed tombstone", err)
	}
}

func TestTraceEarlySignalAndSequenceFence(t *testing.T) {
	s, _ := traceFixture(t)
	ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-early-signal"
	if err := db.HSet(ctx, s.store.keys(op)[0], "phase", "committing").Err(); err != nil {
		t.Fatal(err)
	}
	q := connect.NewRequest(&v1.TraceSignals{OperationId: op, Epoch: 1, EventId: "signal", ResultJson: []byte(`[{"type":"loop.signal.unknown","timestamp":10,"data":{}}]`)})
	if _, err := d.AttachSignals(ctx, q); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal("completion accepted before its seal", err)
	}
	stageTraceFixture(t, s, op, 2)
	q.Msg.Seq = 1
	if _, err := d.AttachSignals(ctx, q); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal("signal on an incorrect final sequence", err)
	}
	q.Msg.Seq = 2
	for range 2 {
		if _, err := d.AttachSignals(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	q.Msg.EventId = "conflict"
	if _, err := d.AttachSignals(ctx, q); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal("conflicting completion accepted", err)
	}
	if err := d.ship(ctx, op); err != nil {
		t.Fatal(err)
	}
	pub := readPublication(t, d, op)
	if pub.Revision != 1 || pub.State != "ready" {
		t.Fatal("missing completion")
	}
}

func TestTraceDisabledPreservesCheckpoint(t *testing.T) {
	tr := localJournal(t)
	tr.diagnostics = newDiagnostics(tr.Service, nil)
	p := tr.input.Plan
	p.TracePolicy = "full"
	p.TracePrefix = traceRoot("", tr.j.User, tr.j.Turn)
	p.TraceExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	if err := tr.replacePlan(p); err != nil {
		t.Fatal(err)
	}
	tr.traceTool(nil, nil)
	tr.traceModel(&v1.StreamModelRequest{Plan: p}, nil, nil, nil)
	tr.partial = &v1.RunRecord{}
	tr.traceDraft()
	if err := tr.checkpoint(running); err != nil {
		t.Fatal(err)
	}
	if tr.j.TraceSeq != 0 || tr.j.TracePrefix != "" || tr.j.TraceIncomplete || len(tr.j.traceRecords) != 0 {
		t.Fatal("capture ran without storage")
	}
	if tr.store.db.Exists(t.Context(), tr.diagnostics.keys(tr.j.Turn)[:2]...).Val() != 0 {
		t.Fatal("disabled trace staged diagnostic data")
	}
	if reopened := reopenLocal(t, tr); reopened.j.TraceSeq != 0 || reopened.state.NextIntent != "model" {
		t.Fatal("disabled recording affected takeover")
	}
}

// Most deleted operations have nothing recorded. Only a turn that can still
// start a recording needs a marker, and only for as long as it can run.
func TestRetirementLeavesNoIdleMarker(t *testing.T) {
	for _, test := range []struct {
		name, phase string
		enabled     bool
		marked      bool
	}{
		{name: "not recording", phase: "running"},
		{name: "unknown turn", enabled: true},
		{name: "finished turn", phase: "done", enabled: true},
		{name: "running turn", phase: "running", enabled: true, marked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, _ := traceFixture(t)
			ctx, db, d, op := t.Context(), s.store.db, s.diagnostics, "op-deleted"
			d.enabled.Store(test.enabled)
			if test.phase != "" {
				if err := db.HSet(ctx, durable.TurnKey(s.cfg.DeploymentID, op), "phase", test.phase).Err(); err != nil {
					t.Fatal(err)
				}
			}
			r, err := d.Retire(ctx, connect.NewRequest(&v1.TraceRetirement{OperationId: op}))
			if err != nil || r.Msg.State != "revoked" {
				t.Fatal(r, err)
			}
			key := d.keys(op)[0]
			if marked := db.Exists(ctx, key).Val() == 1; marked != test.marked {
				t.Fatal("marker", marked)
			}
			if !test.marked {
				return
			}
			if ttl := db.TTL(ctx, key).Val(); ttl <= 24*time.Hour || ttl > 7*24*time.Hour {
				t.Fatal("marker lifetime", ttl)
			}
			stageTraceFixtureUnchecked(t, s, op, 1)
			if db.HExists(ctx, key, "root").Val() || db.LLen(ctx, d.keys(op)[1]).Val() != 0 {
				t.Fatal("recorded a deleted operation")
			}
		})
	}
}

// Nobody continues a turn the host refused, so its recording has to end too.
func TestRejectedTurnEndsItsRecording(t *testing.T) {
	h, s, send := newPlanHost(t, "tool")
	h.progressErr = connect.NewError(connect.CodeAborted, errors.New("HISTORY_CHANGED"))
	send(1)
	waitPhase(t, s, "rejected")
	d, op := s.diagnostics, "op1"
	d.archive = h.archive
	due, err := s.store.db.ZScore(t.Context(), d.keys(op)[3], op).Result()
	if err != nil || due > float64(time.Now().UnixMilli()) {
		t.Fatal("upload waits", due, err)
	}
	if err := d.ship(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	if p := readPublication(t, d, op); p.State != "ready" || p.ExpectedSeq != 1 || p.CoveredSeq != 1 {
		t.Fatal("still recording", p)
	}
}
