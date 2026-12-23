// Package execution owns the host-facing portion of a Turn's Redis partition.
// All keys, version checks and lease transitions are derived here. The caller
// can name a business record, never a Redis key or a database operation.
package execution

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
)

type Store struct {
	DB         *redis.Client
	Deployment string
}

const (
	maxRecords = 1024
	maxPage    = 16 << 20
)

var collectionName = regexp.MustCompile(`^(head|launch|plan|model|tool|link|wait|proxy|delegate|grant|approval|session|receipt|snapshot|evidence|checkpoint|signal|command|context|interaction|code|draft|attempt|handoff|registration|notification|attachment|transfer|external|dispatch|cleanup|recovery)$`)

func identifier(s string) bool {
	return len(s) > 0 && len(s) <= 1024 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func invalid() error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New("invalid execution request"))
}
func unavailable() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("execution store unavailable"))
}
func rejected(reason string) error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New(reason))
}

func (s *Store) keys(turn string) []string {
	key := durable.TurnKey(s.Deployment, turn)
	return []string{key, key + ":records", key + ":recordIndex", key + ":revision"}
}

// A lexicographic index gives stable pagination across inserts and removals.
// The record header is separate from opaque bytes and never decoded as Lua JSON.
var readRecords = redis.NewScript(`
local p=ARGV[1]..string.char(0)
local keys={}
if #ARGV>3 then
 for i=4,#ARGV do keys[#keys+1]=p..ARGV[i] end
else
 local first='['..p
 if ARGV[2]~='' then first='('..p..ARGV[2] end
 keys=redis.call('ZRANGEBYLEX',KEYS[3],first,'('..ARGV[1]..string.char(1),'LIMIT',0,tonumber(ARGV[3])+1)
end
local result={''}
local size=0
for i,k in ipairs(keys) do
 local v=redis.call('HGET',KEYS[2],k)
 if v then
  if i>tonumber(ARGV[3]) or size+#v>16777216 then
   if #ARGV>3 then return {'oversize',false} end
   result[1]=result[#result-1]
   break
  end
  size=size+#v
  result[#result+1]=string.sub(k,#p+1)
  result[#result+1]=v
 end
end
return result`)

func (s *Store) Read(ctx context.Context, req *connect.Request[v1.ExecutionRead]) (*connect.Response[v1.ExecutionPage], error) {
	q := req.Msg
	if !identifier(q.TurnId) || !collectionName.MatchString(q.Collection) || len(q.Ids) > maxRecords || q.Cursor != "" && (!identifier(q.Cursor) || len(q.Ids) != 0) {
		return nil, invalid()
	}
	limit := int(q.Limit)
	if limit == 0 || limit > maxRecords || len(q.Ids) > 0 {
		limit = maxRecords
	}
	args := []any{q.Collection, q.Cursor, limit}
	for _, id := range q.Ids {
		if !identifier(id) {
			return nil, invalid()
		}
		args = append(args, id)
	}
	raw, err := readRecords.Run(ctx, s.DB, s.keys(q.TurnId), args...).Slice()
	if err != nil || len(raw) == 0 {
		return nil, unavailable()
	}
	if len(raw)%2 == 0 {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("reduce execution batch size"))
	}
	page := &v1.ExecutionPage{Cursor: raw[0].(string)}
	for i := 1; i < len(raw); i += 2 {
		fields := strings.SplitN(raw[i+1].(string), ":", 3)
		if len(fields) != 3 {
			return nil, unavailable()
		}
		ver, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return nil, unavailable()
		}
		written, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return nil, unavailable()
		}
		page.Items = append(page.Items, &v1.ExecutionRecord{Collection: q.Collection, Id: raw[i].(string), Version: ver, WrittenAtMs: written, Data: []byte(fields[2])})
	}
	return connect.NewResponse(page), nil
}

// Verify the entire read set before writing any member. Versions are monotonic
// per Turn, so a delayed write cannot replace a removed and recreated record.
var mutateRecords = redis.NewScript(`
local epoch=redis.call('HGET',KEYS[1],'epoch') or '0'
local phase=redis.call('HGET',KEYS[1],'phase') or ''
if epoch~=ARGV[1] then return {-1} end
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
if phase=='claim' or phase=='running' or phase=='dispatched' then
 local untilMs=tonumber(redis.call('HGET',KEYS[1],'leaseUntilMs') or '0')
 if untilMs<=now then return {-1} end
end
for i=2,#ARGV,4 do
 local value=redis.call('HGET',KEYS[2],ARGV[i])
 local version=value and string.match(value,'^%d+') or '0'
 if version~=ARGV[i+1] then return {-2} end
end
local result={now}
for i=2,#ARGV,4 do
 local k=ARGV[i]
 local v=redis.call('INCR',KEYS[4])
 if ARGV[i+2]=='1' then
  redis.call('HDEL',KEYS[2],k)
  redis.call('ZREM',KEYS[3],k)
 else
  redis.call('HSET',KEYS[2],k,v..':'..string.format('%.0f',now)..':'..ARGV[i+3])
  redis.call('ZADD',KEYS[3],0,k)
 end
 result[#result+1]=v
end
return result`)

func (s *Store) Mutate(ctx context.Context, req *connect.Request[v1.ExecutionMutation]) (*connect.Response[v1.ExecutionPage], error) {
	q := req.Msg
	if !identifier(q.TurnId) || len(q.Records) == 0 || len(q.Records) > maxRecords {
		return nil, invalid()
	}
	args := []any{q.Epoch}
	seen := make(map[string]bool)
	size := 0
	for _, r := range q.Records {
		if r == nil || !collectionName.MatchString(r.Collection) || !identifier(r.Id) {
			return nil, invalid()
		}
		key := r.Collection + "\x00" + r.Id
		size += len(r.Data) + len(key) + 64
		if size > maxPage || seen[key] || r.Remove && (r.Version == 0 || len(r.Data) != 0) {
			return nil, invalid()
		}
		seen[key] = true
		args = append(args, key, r.Version, r.Remove, r.Data)
	}
	raw, err := mutateRecords.Run(ctx, s.DB, s.keys(q.TurnId), args...).Int64Slice()
	if err != nil || len(raw) == 0 {
		return nil, unavailable()
	}
	switch raw[0] {
	case -1:
		return nil, rejected("execution epoch or lease expired")
	case -2:
		return nil, connect.NewError(connect.CodeAborted, errors.New("execution version changed"))
	}
	if len(raw) != len(q.Records)+1 {
		return nil, unavailable()
	}
	page := new(v1.ExecutionPage)
	for i, r := range q.Records {
		page.Items = append(page.Items, &v1.ExecutionRecord{Collection: r.Collection, Id: r.Id, Version: uint64(raw[i+1]), WrittenAtMs: raw[0], Remove: r.Remove})
	}
	return connect.NewResponse(page), nil
}

var retireRecords = redis.NewScript(`
local phase=redis.call('HGET',KEYS[1],'phase')
local epoch=redis.call('HGET',KEYS[1],'epoch') or '0'
if epoch~=ARGV[1] then return 0 end
local abandoned=ARGV[4]=='1'
local deleted=ARGV[2]=='1'
if abandoned and phase and phase~='rejected' then return 0 end
if not abandoned and not deleted and phase and phase~='done' then return 0 end
if redis.call('SCARD',KEYS[5])>0 then
 if not abandoned and not deleted then return 0 end
 -- A rejected worker must not discard a concurrent deletion. Only the
 -- confirmed deletion path may acknowledge the corresponding cleanup.
 -- Remove its index and all obsolete tasks in the same partition. Check
 -- the entire ownership set first so no foreign work can be removed.
 local items=redis.call('SMEMBERS',KEYS[5])
 for _,id in ipairs(items) do
   local due=redis.call('HGET',id,'due')
   if redis.call('HGET',id,'turn')~=KEYS[1] or not due or (abandoned and due==KEYS[11]) then return 0 end
 end
 for _,id in ipairs(items) do
   redis.call('ZREM',redis.call('HGET',id,'due'),id)
   redis.call('UNLINK',id)
 end
 redis.call('UNLINK',KEYS[5])
end
redis.call('HDEL',KEYS[10],ARGV[3])
redis.call('ZREM',KEYS[8],ARGV[3])
redis.call('ZREM',KEYS[9],ARGV[3])
redis.call('UNLINK',KEYS[1],KEYS[2],KEYS[3],KEYS[4],KEYS[6],KEYS[7],KEYS[12])
return 1`)

func (s *Store) Retire(ctx context.Context, req *connect.Request[v1.RetireExecution]) (*connect.Response[v1.ExecutionPage], error) {
	q := req.Msg
	if !identifier(q.TurnId) || (q.Abandoned && q.Deleted) {
		return nil, invalid()
	}
	keys := s.keys(q.TurnId)
	prefix := durable.Prefix(s.Deployment, durable.Partition(q.TurnId))
	keys = append(keys, keys[0]+":pending", keys[0]+":parts", keys[0]+":commands", prefix+"runnable", prefix+"retire", prefix+"scopes", prefix+"due:cleanup", keys[0]+":draft")
	ok, err := retireRecords.Run(ctx, s.DB, keys, q.ThroughEpoch, q.Deleted, q.TurnId, q.Abandoned).Int()
	if err != nil {
		return nil, unavailable()
	}
	if ok != 1 {
		return nil, rejected(fmt.Sprintf("turn still active or pending at epoch %d", q.ThroughEpoch))
	}
	return connect.NewResponse(new(v1.ExecutionPage)), nil
}
