package worker

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// The draft stores only a bounded prefix of visible text. It is never a
// tool request, a signed reasoning continuation or a completion receipt.
// A full queue or an unavailable cache can lose draft bytes without
// blocking the provider stream. Commit is still fenced by PostgreSQL.
const draftBytes = 64 << 10

type draftProgress struct {
	last  time.Time
	bytes int
}
type draftUpdate struct {
	keys     []string
	owner    string
	revision uint64
	epoch    uint64
	run      *v1.RunRecord
}

var writeDraft = redis.NewScript(`
local t=redis.call("TIME")
if redis.call("HGET",KEYS[1],"phase")~="dispatched" or redis.call("HGET",KEYS[1],"epoch")~=ARGV[4] or
   redis.call("HGET",KEYS[1],"claimId")~=ARGV[1] or redis.call("HGET",KEYS[1],"revision")~=ARGV[2] or
   tonumber(redis.call("HGET",KEYS[1],"leaseUntilMs") or 0)<=t[1]*1000+math.floor(t[2]/1000) then return 0 end
redis.call("SET",KEYS[2],ARGV[4]..":"..ARGV[3],"EX",1800)
return 1`)

// A delayed cleanup for epoch N cannot delete the draft of N+1. Keep
// exactly one object per Turn so final retirement never needs a key scan.
var clearDraft = redis.NewScript(`
local epoch=ARGV[1]..":"
if redis.call("GETRANGE",KEYS[2],0,#epoch-1)==epoch then return redis.call("UNLINK",KEYS[2]) end
return 0`)

func (s *sharedJournal) draftKeys(j *job) []string {
	key := durable.TurnKey(s.deployment, j.Turn)
	return []string{key, key + ":draft"}
}
func draftDomain(key string, epoch, revision uint64) string {
	return key + ":" + strconv.FormatUint(epoch, 10) + ":" + strconv.FormatUint(revision, 10)
}
func (p *draftProgress) stage(t *turn, run *v1.RunRecord, text string) {
	if t.shared == nil || t.j.SharedID == "" || text == "" || p.bytes >= draftBytes || p.bytes == len(text) ||
		time.Since(p.last) < time.Second && len(text)-p.bytes < 16384 {
		return
	}
	end := min(len(text), draftBytes)
	for end < len(text) && !utf8.RuneStart(text[end]) {
		end--
	}
	if end <= p.bytes {
		return
	}
	at := time.Now()
	j := t.j
	r := &v1.RunRecord{AttemptId: run.AttemptId, IterationNo: run.IterationNo, RequestKey: run.RequestKey, Digest: run.Digest, Provider: run.Provider, Model: run.Model, StartedAtMs: run.StartedAtMs, FinishedAtMs: at.UnixMilli(),
		FinishReason: "interrupted", ErrorClass: "incomplete", Response: &v1.ModelMessage{Role: "assistant", Content: strings.Clone(text[:end]), Id: run.AttemptId, Provider: run.Provider, RouteRef: run.Response.GetRouteRef()}}
	p.bytes, p.last = end, at
	if len(text) >= draftBytes {
		p.bytes = draftBytes
	}
	t.shared.offer(draftUpdate{keys: t.shared.draftKeys(j), epoch: j.Epoch, owner: j.ClaimID, revision: j.RecordRevision, run: r})
}
func (s *sharedJournal) offer(u draftUpdate) {
	select {
	case s.drafts <- u:
	default:
		s.dropped.Add(1)
	}
}
func (s *sharedJournal) saveDraft(ctx context.Context, u draftUpdate) error {
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if u.run == nil {
		return clearDraft.Run(call, s.db, u.keys, u.epoch).Err()
	}
	raw, err := wire.Marshal(u.run)
	if err != nil {
		return err
	}
	signed := s.signed(draftDomain(u.keys[1], u.epoch, u.revision), raw)
	return writeDraft.Run(call, s.db, u.keys, u.owner, u.revision, signed, u.epoch).Err()
}
func (s *Service) writeDrafts(ctx context.Context) {
	defer s.wg.Done()
	for {
		select {
		case <-s.stop:
			return
		case <-ctx.Done():
			return
		case u := <-s.shared.drafts:
			if s.shared.saveDraft(ctx, u) != nil {
				s.shared.dropped.Add(1)
			}
		}
	}
}

// Only the bounded streaming draft can expire during a running Turn.
func (t *turn) retire(epoch uint64) {
	if t.shared != nil && epoch > 0 {
		t.shared.offer(draftUpdate{keys: t.shared.draftKeys(t.j), epoch: epoch})
	}
}

func (t *turn) restoreDraft(d *v1.RecoveryDelta, epoch, revision uint64, attempt string) {
	c := t.shared
	if c == nil || t.j.SharedID != c.deployment || attempt == "" {
		return
	}
	key := c.draftKeys(t.j)[1]
	ctx, cancel := context.WithTimeout(context.Background(), checkpointTimeout)
	defer cancel()
	raw, err := c.db.Get(ctx, key).Bytes()
	if err != nil {
		return
	}
	signed, ok := bytes.CutPrefix(raw, []byte(strconv.FormatUint(epoch, 10)+":"))
	if !ok {
		return
	}
	payload, ok := c.verify(draftDomain(key, epoch, revision), signed)
	r := new(v1.RunRecord)
	if !ok || proto.Unmarshal(payload, r) != nil || r.AttemptId != attempt || r.IterationNo != uint32(len(d.Runs)+1) || r.Response.GetRole() != "assistant" ||
		len(r.Response.Content) == 0 || len(r.Response.Content) > draftBytes || len(r.Response.ToolCalls) != 0 || len(r.ActionIds) != 0 || r.Response.Reasoning != "" || r.Response.Signature != "" || r.FinishReason != "interrupted" {
		return
	}
	r.Inputs, d.Pending = d.Pending, nil
	d.Runs = append(d.Runs, r)
	t.partial = r
}

func (t *turn) traceDraft() {
	r := t.partial
	if r == nil || t.j.TracePrefix == "" {
		return
	}
	t.j.TraceIncomplete = true
	step := &v1.TraceStep{Type: "call_llm", IterationNo: r.IterationNo, AttemptId: r.AttemptId, StartMs: r.StartedAtMs, EndMs: max(r.StartedAtMs, r.FinishedAtMs)}
	t.capture(step, map[string]any{"context": map[string]any{"phase": "call_llm", "payload": map[string]any{"model": r.Model, "provider": r.Provider}}, "totalCost": 0, "totalTokens": 0, "content": r.Response.Content, "messagesDelta": []*v1.ModelMessage{r.Response}},
		map[string]any{"model": r.Model, "provider": r.Provider, "requestKey": r.RequestKey, "digest": r.Digest, "inputSource": "missing", "disposition": "unknown", "draftRecovered": true, "finishReason": "interrupted", "errorClass": "incomplete"})
}
