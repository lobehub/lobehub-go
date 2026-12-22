package worker

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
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
	lease    int64
	run      *v1.RunRecord
}

var writeDraft = redis.NewScript(`
if redis.call("GET",KEYS[1]) ~= ARGV[1] or redis.call("HGET",KEYS[2],"revision") ~= ARGV[2] then return 0 end
local now=redis.call("TIME")
if tonumber(ARGV[3]) <= now[1]*1000+math.floor(now[2]/1000) then return 0 end
local ttl=redis.call("PTTL",KEYS[2])
if ttl<=0 then return 0 end
redis.call("SET",KEYS[3],ARGV[4],"PX",ttl)
return 1
`)
var clearCheckpoint = redis.NewScript(`
if redis.call("GET",KEYS[1])==ARGV[1] then
 redis.call("SET",KEYS[1],string.sub(ARGV[1],1,21).."closed","EX",ARGV[2])
end
return redis.call("UNLINK",KEYS[2],KEYS[3])
`)

func (s *sharedJournal) draftKeys(j *job, epoch uint64) []string {
	keys := s.keys(j, epoch)
	return append(keys, keys[1]+":draft")
}
func draftDomain(k string, revision uint64) string { return k + ":" + strconv.FormatUint(revision, 10) }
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
	t.shared.offer(draftUpdate{keys: t.shared.draftKeys(j, j.Epoch), owner: ownerID(j), revision: j.RecordRevision, lease: t.input.Plan.LeaseUntilMs, run: r})
}
func ownerID(j *job) string { return fmt.Sprintf("%020d:%s", j.Epoch, j.ClaimID) }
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
	ttl := int64(checkpointTTL / time.Second)
	if u.run == nil {
		return clearCheckpoint.Run(call, s.db, u.keys, u.owner, ttl).Err()
	}
	raw, err := wire.Marshal(u.run)
	if err != nil {
		return err
	}
	signed := s.signed(draftDomain(u.keys[2], u.revision), raw)
	return writeDraft.Run(call, s.db, u.keys, u.owner, u.revision, u.lease, signed).Err()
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

// The generation-specific hash is no longer needed after the host accepts
// the receipt, Park or Commit. Only the small epoch fence survives until TTL.
func (t *turn) retire(epoch uint64) {
	if t.shared != nil && t.j.SharedID == t.shared.deployment && epoch > 0 {
		var owner string
		if epoch == t.j.Epoch {
			owner = ownerID(t.j)
		}
		t.shared.offer(draftUpdate{keys: t.shared.draftKeys(t.j, epoch), owner: owner})
	}
}

func (t *turn) restoreDraft(d *v1.RecoveryDelta, epoch, revision uint64, attempt string) {
	c := t.shared
	if c == nil || t.j.SharedID != c.deployment || attempt == "" {
		return
	}
	key := c.draftKeys(t.j, epoch)[2]
	ctx, cancel := t.checkpointContext()
	defer cancel()
	raw, err := c.db.Get(ctx, key).Bytes()
	if err != nil {
		return
	}
	payload, ok := c.verify(draftDomain(key, revision), raw)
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
	if r == nil || t.input.Plan.TracePolicy != "full" {
		return
	}
	t.j.TraceIncomplete = true
	step := &v1.TraceStep{Type: "call_llm", IterationNo: r.IterationNo, AttemptId: r.AttemptId, StartMs: r.StartedAtMs, EndMs: max(r.StartedAtMs, r.FinishedAtMs)}
	t.capture(step, map[string]any{"context": map[string]any{"phase": "call_llm", "payload": map[string]any{"model": r.Model, "provider": r.Provider}}, "totalCost": 0, "totalTokens": 0, "content": r.Response.Content, "messagesDelta": []*v1.ModelMessage{r.Response}},
		map[string]any{"model": r.Model, "provider": r.Provider, "requestKey": r.RequestKey, "digest": r.Digest, "inputSource": "missing", "disposition": "unknown", "draftRecovered": true, "finishReason": "interrupted", "errorClass": "incomplete"})
}
