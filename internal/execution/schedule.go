package execution

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	random "math/rand/v2"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
	"github.com/lobehub/lobehub-go/internal/durable"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// Separate due sets prevent a backlog in one consumer from starving the rest.
var limits = map[string]int{"delivery": 32, "signal": 4, "admission": 32, "cleanup": 32, "tools": 16, "settlement": 16, "checkpoint": 16, "archive": 4, "notification": 32, "recovery": 32}

func (s *Store) eventKeys(turn, queue, id string) []string {
	prefix := durable.Prefix(s.Deployment, durable.Partition(turn))
	key := durable.TurnKey(s.Deployment, turn)
	sha := sha256.Sum256([]byte(turn + "\x00" + queue + "\x00" + id))
	return []string{prefix + "due:" + queue, prefix + "event:" + hex.EncodeToString(sha[:]), key + ":pending", key}
}

// Delivery is at least once. The item survives a dead consumer. A new lease
// replaces the previous one even if a late response arrives after reclaim.
var schedule = redis.NewScript(`
local lease=redis.call('HGET',KEYS[2],'lease')
if ARGV[1]=='' then
 if lease then
  if redis.call('HGET',KEYS[2],'digest')==ARGV[4] then return 0 end
  return -2
 end
elseif not lease or lease~=ARGV[1] then
 return -1
end
redis.call('HSET',KEYS[2],'turn',KEYS[4],'due',KEYS[1],'lease','','body',ARGV[3],'digest',ARGV[4],'sealed',ARGV[5])
redis.call('SADD',KEYS[3],KEYS[2])
redis.call('ZADD',KEYS[1],ARGV[2],KEYS[2])
return 1`)

func (s *Store) Schedule(ctx context.Context, r *connect.Request[v1.ScheduleRequest]) (*connect.Response[v1.Scheduled], error) {
	q := r.Msg
	if limits[q.Queue] == 0 || !identifier(q.TurnId) || !identifier(q.Id) || len(q.Payload) > maxPage-4096 || q.DueAtMs < 0 || q.DueAtMs > 1<<53 || len(q.Lease) > 128 {
		return nil, invalid()
	}
	body, err := proto.Marshal(&v1.ScheduleRequest{TurnId: q.TurnId, Queue: q.Queue, Id: q.Id, Payload: q.Payload, DueAtMs: q.DueAtMs, AfterCommit: q.AfterCommit})
	if err != nil {
		return nil, invalid()
	}
	digest := sha256.Sum256(append([]byte{boolByte(q.AfterCommit)}, q.Payload...))
	code, err := schedule.Run(ctx, s.DB, s.eventKeys(q.TurnId, q.Queue, q.Id), q.Lease, q.DueAtMs, body, digest[:], q.AfterCommit).Int()
	if err != nil {
		return nil, unavailable()
	}
	if code == -2 {
		return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("scheduled item content changed"))
	}
	if code == -1 {
		return nil, rejected("delivery lease replaced")
	}
	return connect.NewResponse(&v1.Scheduled{Accepted: code == 1}), nil
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

var cancel = redis.NewScript(`
local lease=redis.call('HGET',KEYS[2],'lease')
if not lease or lease~=ARGV[1] then return 0 end
redis.call('ZREM',KEYS[1],KEYS[2])
redis.call('SREM',KEYS[3],KEYS[2])
redis.call('UNLINK',KEYS[2])
return 1`)

func (s *Store) Cancel(ctx context.Context, r *connect.Request[v1.CancelRequest]) (*connect.Response[v1.Scheduled], error) {
	q := r.Msg
	if limits[q.Queue] == 0 || !identifier(q.TurnId) || !identifier(q.Id) || len(q.Lease) > 128 {
		return nil, invalid()
	}
	accepted, err := cancel.Run(ctx, s.DB, s.eventKeys(q.TurnId, q.Queue, q.Id), q.Lease).Int()
	if err != nil {
		return nil, unavailable()
	}
	return connect.NewResponse(&v1.Scheduled{Accepted: accepted == 1}), nil
}

// Use Redis time for all leases. A sealed event only becomes eligible after
// the host confirms Commit. A failed/ambiguous Commit cannot publish effects.
var due = redis.NewScript(`
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local inspect=ARGV[4]=='1'
local ids={}
if #KEYS==2 then
 local score=redis.call('ZSCORE',KEYS[1],KEYS[2])
 if score and (inspect or tonumber(score)<=now) then ids[1]=KEYS[2] end
else
 ids=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now,'LIMIT',0,ARGV[1])
end
local items={}
local n=0
for i,id in ipairs(ids) do
 local event=redis.call('HMGET',id,'turn','sealed','body')
 if not event[1] or not event[3] then
  return redis.error_reply('missing scheduled item')
 end
 local committed=true
 if event[2]=='1' and not inspect then
  local phase=redis.call('HGET',event[1],'phase')
  committed=phase=='notifying' or phase=='done'
 end
 if committed then
  if n+#event[3]>tonumber(ARGV[5]) then break end
  local lease=''
  if not inspect then
   lease=ARGV[3]..':'..i
   redis.call('HSET',id,'lease',lease)
   redis.call('ZADD',KEYS[1],now+tonumber(ARGV[2]),id)
  end
  n=n+#event[3]
  items[#items+1]=event[3]
  items[#items+1]=lease
 else
  redis.call('ZADD',KEYS[1],now+5000,id)
 end
end
return items`)

func (s *Store) Due(ctx context.Context, r *connect.Request[v1.DueRequest]) (*connect.Response[v1.DueResponse], error) {
	q := r.Msg
	limit := limits[q.Queue]
	if limit == 0 || (q.Id != "" || q.TurnId != "") && (!identifier(q.Id) || !identifier(q.TurnId)) {
		return nil, invalid()
	}
	if q.Limit > 0 {
		limit = min(limit, int(q.Limit))
	}
	duration := q.LeaseMs
	if duration == 0 {
		duration = 30000
	}
	if duration > 600000 {
		return nil, invalid()
	}
	response := new(v1.DueResponse)
	budget := maxPage
	offset := random.IntN(durable.Partitions)
	for n := 0; n < durable.Partitions && len(response.Items) < limit && budget > 0; n++ {
		p := (n + offset) % durable.Partitions
		keys := []string{durable.Prefix(s.Deployment, p) + "due:" + q.Queue}
		if q.Id != "" {
			keys = s.eventKeys(q.TurnId, q.Queue, q.Id)[:2]
		}
		token := rand.Text()
		raw, err := due.Run(ctx, s.DB, keys, limit-len(response.Items), duration, token, q.InspectOnly, budget).StringSlice()
		if err != nil || len(raw)%2 != 0 {
			return nil, unavailable()
		}
		for i := 0; i < len(raw); i += 2 {
			item := new(v1.ScheduleRequest)
			if proto.Unmarshal([]byte(raw[i]), item) != nil {
				return nil, unavailable()
			}
			item.Lease = raw[i+1]
			budget -= len(raw[i])
			response.Items = append(response.Items, item)
		}
		if q.Id != "" {
			break
		}
	}
	return connect.NewResponse(response), nil
}

// A short grace period lets in-flight reads drain. Never release execution
// evidence while a pending settlement or deletion still refers to the Turn.
func (s *Store) Collect(ctx context.Context, p int) error {
	key := durable.Prefix(s.Deployment, p) + "retire"
	now, err := s.DB.Time(ctx).Result()
	if err != nil {
		return err
	}
	turns, err := s.DB.ZRangeArgs(ctx, redis.ZRangeArgs{Key: key, Start: "-inf", Stop: now.UnixMilli(), ByScore: true, Count: 32}).Result()
	if err != nil {
		return err
	}
	for _, turn := range turns {
		epoch, err := s.DB.HGet(ctx, durable.TurnKey(s.Deployment, turn), "epoch").Uint64()
		if err != nil && !errors.Is(err, redis.Nil) {
			return err
		}
		_, err = s.Retire(ctx, connect.NewRequest(&v1.RetireExecution{TurnId: turn, ThroughEpoch: epoch}))
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			err = s.DB.ZAddXX(ctx, key, redis.Z{Member: turn, Score: float64(now.Add(time.Minute).UnixMilli())}).Err()
		}
		if err != nil {
			return err
		}
	}
	return nil
}
