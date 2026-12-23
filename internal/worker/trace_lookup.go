package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	rpc "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1/loopv1connect"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

func (s *Service) registerTrace(register func(string, http.Handler)) {
	register(rpc.NewTraceServiceHandler(s.diagnostics, connect.WithReadMaxBytes(1<<20)))
}

type publicationCursor struct {
	at       int64
	sequence int64
}

func parsePublicationCursor(raw string) (publicationCursor, error) {
	if raw == "" {
		return publicationCursor{}, nil
	}
	a, b, ok := strings.Cut(raw, "-")
	at, e := strconv.ParseInt(a, 10, 64)
	seq, f := strconv.ParseInt(b, 10, 32)
	if !ok || e != nil || f != nil || at < 0 || at > maxSequence || seq < 0 || raw != fmt.Sprintf("%d-%d", at, seq) {
		return publicationCursor{}, invalid("invalid publication cursor")
	}
	return publicationCursor{at, seq}, nil
}

// Per-slot stream IDs remain unique when replicas publish at the same
// microsecond. The public cursor orders those streams without a PG table.
func decodePublication(raw, id string, p int) (*v1.TracePublication, error) {
	var v v1.TracePublication
	cursor, err := parsePublicationCursor(id)
	if err != nil || cursor.at <= 0 || cursor.sequence > (1<<31-1)/durable.Partitions || proto.Unmarshal([]byte(raw), &v) != nil || !validID(v.OperationId) || durable.Partition(v.OperationId) != p {
		return nil, unavailable()
	}
	v.PublishedAtUs = cursor.at
	v.Cursor = fmt.Sprintf("%d-%d", cursor.at, cursor.sequence*durable.Partitions+int64(p))
	return &v, nil
}

func (d *diagnostics) current(ctx context.Context, ids []string) (map[string]*v1.TracePublication, error) {
	result := make(map[string]*v1.TracePublication, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	db := d.service.store.db
	batch := db.Pipeline()
	cmds := make(map[string]*redis.SliceCmd, len(ids))
	for _, id := range ids {
		if !validID(id) {
			return nil, invalid("invalid operation id")
		}
		if cmds[id] == nil {
			cmds[id] = batch.HMGet(ctx, d.keys(id)[0], "published", "cursor", "retired")
		}
	}
	if _, err := batch.Exec(ctx); err != nil {
		return nil, unavailable()
	}
	for id, cmd := range cmds {
		data := cmd.Val()
		if len(data) != 3 || data[0] == nil || data[1] == nil {
			continue
		}
		pub, err := decodePublication(data[0].(string), data[1].(string), durable.Partition(id))
		if err != nil || pub.OperationId != id {
			return nil, unavailable()
		}
		if pub.State != "expired" && pub.State != "revoked" && (data[2] != nil || pub.ExpiresAtMs <= time.Now().UnixMilli()) {
			state := "expired"
			if data[2] == "revoked" {
				state = "revoked"
			}
			pub = &v1.TracePublication{OperationId: id, Revision: pub.Revision, State: state, Cursor: pub.Cursor, PublishedAtUs: pub.PublishedAtUs, ExpiresAtMs: pub.ExpiresAtMs}
		}
		result[id] = pub
	}
	return result, nil
}

// Each shard closes a microsecond interval while reading its local stream.
// Return only the common closed prefix. A late append in an earlier shard
// must receive a cursor above this watermark, even on a clock adjustment.
var readPublicationPage = redis.NewScript(`
 local t=redis.call('TIME')
 local stamp=math.max(t[1]*1000000+t[2],tonumber(redis.call('GET',KEYS[2]) or 0))
 redis.call('SET',KEYS[2],string.format('%.0f',stamp))
 local page={stamp}
 for _,row in ipairs(redis.call('XRANGE',KEYS[1],ARGV[1],'+','COUNT',ARGV[2])) do
   table.insert(page,row[1])
   table.insert(page,row[2][2])
 end
 return page
`)

func (d *diagnostics) Lookup(ctx context.Context, r *connect.Request[v1.TraceLookup]) (*connect.Response[v1.TracePublications], error) {
	q := r.Msg
	out := new(v1.TracePublications)
	if !q.Feed {
		if len(q.OperationIds) > 256 || q.Cursor != "" {
			return nil, invalid("invalid trace lookup")
		}
		values, err := d.current(ctx, q.OperationIds)
		if err != nil {
			return nil, err
		}
		for _, id := range q.OperationIds {
			if v := values[id]; v != nil {
				out.Items = append(out.Items, v)
			}
		}
		return connect.NewResponse(out), nil
	}
	if len(q.OperationIds) != 0 || q.Limit == 0 || q.Limit > 256 {
		return nil, invalid("invalid publication page")
	}
	after, err := parsePublicationCursor(q.Cursor)
	if err != nil {
		return nil, err
	}
	pages, err := d.readTraceShards(ctx, readPublicationPage, func(p int) ([]string, []any) {
		n := after.sequence / durable.Partitions
		if int64(p) <= after.sequence%durable.Partitions {
			n++
		}
		start := fmt.Sprintf("%d-%d", after.at, n)
		feed := d.feed(p)
		return []string{feed, feed + ":watermark"}, []any{start, q.Limit}
	})
	if err != nil {
		return nil, unavailable()
	}
	type item struct {
		cursor      publicationCursor
		publication *v1.TracePublication
	}
	candidates := make([]item, 0, len(pages)*int(q.Limit))
	boundary := int64(maxSequence)
	for p, cmd := range pages {
		data, err := cmd.Slice()
		if err != nil || len(data) == 0 || len(data)%2 != 1 {
			return nil, unavailable()
		}
		stamp, ok := data[0].(int64)
		if !ok || stamp <= 0 {
			return nil, unavailable()
		}
		boundary = min(boundary, stamp)
		for i := 1; i < len(data); i += 2 {
			id, idOK := data[i].(string)
			raw, bodyOK := data[i+1].(string)
			if !idOK || !bodyOK {
				return nil, unavailable()
			}
			pub, err := decodePublication(raw, id, p)
			if err != nil {
				return nil, err
			}
			key, err := parsePublicationCursor(pub.Cursor)
			if err != nil {
				return nil, unavailable()
			}
			candidates = append(candidates, item{key, pub})
		}
	}
	slices.SortFunc(candidates, func(a, b item) int {
		if a.cursor.at < b.cursor.at {
			return -1
		}
		if a.cursor.at > b.cursor.at {
			return 1
		}
		return int(a.cursor.sequence - b.cursor.sequence)
	})
	candidates = candidates[:min(len(candidates), int(q.Limit))]
	for len(candidates) > 0 && candidates[len(candidates)-1].cursor.at > boundary {
		candidates = candidates[:len(candidates)-1]
	}
	ids := make([]string, len(candidates))
	for i, item := range candidates {
		ids[i] = item.publication.OperationId
	}
	active, err := d.current(ctx, ids)
	if err != nil {
		return nil, err
	}
	out.Cursor = q.Cursor
	for _, entry := range candidates {
		pub := entry.publication
		latest := active[pub.OperationId]
		if latest == nil || latest.State == "expired" || latest.State == "revoked" {
			tombstone := "revoked"
			if latest != nil {
				tombstone = latest.State
			} else if pub.ExpiresAtMs <= time.Now().UnixMilli() {
				tombstone = "expired"
			}
			pub = &v1.TracePublication{OperationId: pub.OperationId, State: tombstone, Revision: pub.Revision, Cursor: pub.Cursor,
				PublishedAtUs: pub.PublishedAtUs, ExpiresAtMs: pub.ExpiresAtMs}
		}
		out.Items = append(out.Items, pub)
		out.Cursor = pub.Cursor
	}
	return connect.NewResponse(out), nil
}

var attachTraceSignals = redis.NewScript(`
local key=KEYS[1]
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
if redis.call('HEXISTS',key,'retired')==1 or redis.call('HEXISTS',key,'blocked')==1 then return 0 end
local expires=tonumber(redis.call('HGET',key,'expires') or 0)
if expires==0 and ARGV[6]=='1' then
  -- The host can complete a signal before Commit returns to the worker.
  -- An enabled producer must first install its seal, including empty traces.
  local phase=redis.call('HGET',KEYS[6],'phase')
  if phase and phase~='done' and phase~='rejected' then return -1 end
end
if expires<=now then return 0 end
if redis.call('HGET',key,'epoch')~=ARGV[2] or redis.call('HEXISTS',key,'seal')~=1 then return -1 end
if ARGV[5]~='0' and redis.call('HGET',key,'sealSeq')~=ARGV[5] then return -2 end
local old=redis.call('HGET',key,'signalID')
if old then
 if old==ARGV[3] and redis.call('HGET',key,'signals')==ARGV[4] then return 1 end
 return -2
end
redis.call('HSET',key,'signalID',ARGV[3],'signals',ARGV[4])
redis.call('ZADD',KEYS[4],'LT',now,ARGV[1])
return 1
`)

func (d *diagnostics) AttachSignals(ctx context.Context, r *connect.Request[v1.TraceSignals]) (*connect.Response[v1.TraceAck], error) {
	q := r.Msg
	var events []struct {
		Type      string
		Timestamp int64
		Data      map[string]any
	}
	if !validID(q.OperationId) || !validID(q.EventId) || q.Epoch == 0 || len(q.ResultJson) > 512<<10 || !traceSafe(q.ResultJson) ||
		json.Unmarshal(q.ResultJson, &events) != nil || len(events) == 0 || len(events) > 1024 {
		return nil, invalid("invalid diagnostic events")
	}
	for _, v := range events {
		if v.Timestamp < 0 || v.Data == nil {
			return nil, invalid("invalid diagnostic event")
		}
		switch v.Type {
		case "agent_signal.source", "agent_signal.signal", "agent_signal.action", "agent_signal.result", "loop.signal.unknown":
		default:
			return nil, invalid("unsupported diagnostic event")
		}
	}
	keys := append(d.keys(q.OperationId)[:5:5], durable.TurnKey(d.service.cfg.DeploymentID, q.OperationId))
	res, err := attachTraceSignals.Run(ctx, d.service.store.db, keys, q.OperationId, q.Epoch, q.EventId, q.ResultJson, q.Seq, d.enabled.Load()).Int()
	if err != nil {
		return nil, unavailable()
	}
	switch res {
	case -2:
		return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("signal already attached"))
	case -1:
		return nil, unavailable()
	case 0:
		return connect.NewResponse(&v1.TraceAck{State: "unrecorded"}), nil
	}
	return connect.NewResponse(&v1.TraceAck{State: "accepted"}), nil
}

var requestRetirement = redis.NewScript(`
local key=KEYS[1]
if redis.call('HEXISTS',key,'retired')==1 then return 0 end
-- Without a recording there is nothing to delete. A live turn could still
-- start one, so its marker outlasts the longest wait for an approval.
if redis.call('HEXISTS',key,'root')==0 then
 local phase=redis.call('HGET',KEYS[6],'phase')
 if ARGV[2]~='1' or not phase or phase=='done' or phase=='rejected' then return 0 end
 redis.call('HSET',key,'retired','revoked')
 redis.call('EXPIRE',key,7*86400)
 return 1
end
redis.call('HSET',key,'retired','revoked')
redis.call('ZADD',KEYS[5],0,ARGV[1])
return 1
`)

func (d *diagnostics) Retire(ctx context.Context, r *connect.Request[v1.TraceRetirement]) (*connect.Response[v1.TraceAck], error) {
	id := r.Msg.OperationId
	if !validID(id) {
		return nil, invalid("invalid operation id")
	}
	keys := append(d.keys(id)[:5:5], durable.TurnKey(d.service.cfg.DeploymentID, id))
	_, err := requestRetirement.Run(ctx, d.service.store.db, keys, id, d.enabled.Load()).Int()
	if err != nil {
		return nil, unavailable()
	}
	return connect.NewResponse(&v1.TraceAck{State: "revoked"}), nil
}
