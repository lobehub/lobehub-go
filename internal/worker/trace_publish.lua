-- Publication, cursor allocation and producer acknowledgement are one
-- per-partition transaction. The token alone is insufficient after expiry.
local meta,queue,stats,due,expiry,feed,events,watermark,tombstones=unpack(KEYS)
local op,token,body,action,previous=unpack(ARGV)
local function get(k) return redis.call('HGET',meta,k) end
local function num(k) return tonumber(get(k) or 0) end
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
if get('token')~=token or num('leaseUntil')<=now then return 0 end
for i,expected in ipairs({'hash','list','hash','zset','zset','stream','set','string','zset'}) do
  local kind=redis.call('TYPE',KEYS[i]).ok
  if kind~='none' and kind~=expected then return -1 end
end
if action=='sweep' then
  if not get('retired') or not get('recheckAt') or num('recheckAt')>now then return -1 end
  redis.call('ZREM',due,op)
  redis.call('ZREM',expiry,op)
  -- A pod that wakes much later still cannot re-start a revoked capture.
  local expires=math.max(num('expires'),now+86400000)
  redis.call('HDEL',meta,'leaseUntil','token','root','recheckAt','failures')
  redis.call('PEXPIREAT',meta,expires)
  return 1
end
if (get('published') or '')~=previous then return -1 end
local deleting=action=='delete'
if not deleting and (get('retired') or num('expires')<=now) then
  redis.call('HDEL',meta,'token','leaseUntil')
  redis.call('ZREM',due,op)
  redis.call('ZADD',expiry,now,op)
  return 0
end
if deleting and not get('retired') then return -1 end
local consumed=(deleting or action=='quarantine') and num('bytes') or num('batchBytes')
local total=tonumber(redis.call('HGET',stats,'bytes') or 0)
if not total or consumed<0 or num('bytes')<consumed or total<consumed then return -1 end
if not deleting and (not get('count') or num('count')>redis.call('LLEN',queue) or
    num('uploadEpoch')>num('epoch')) then return -1 end

-- Readers seal a per-shard time boundary. The next publication always falls
-- strictly after that boundary, even when the Redis clock moves backwards.
local us=math.max(t[1]*1000000+t[2],tonumber(redis.call('GET',watermark) or 0)+1)
local last=redis.call('XREVRANGE',feed,'+','-','COUNT',1)
if #last>0 then us=math.max(us,tonumber(string.match(last[1][1],'^([0-9]+)'))+1) end
local stamp=string.format('%.0f',us)
local cursor=redis.call('XADD',feed,stamp..'-*','body',body)
redis.call('SET',watermark,stamp)
redis.call('ZREM',due,op)
if deleting then
  local expires=get('expires')
  local reason=get('retired')
  redis.call('HINCRBY',stats,'bytes',-consumed)
  if num('held')>0 then redis.call('HINCRBY',stats,'held',-num('held')) end
  local ids=redis.call('SPOP',events,256)
  if #ids>0 then redis.call('XDEL',feed,unpack(ids)) end
  redis.call('ZADD',tombstones,now+86400000,cursor)
  -- Retain just the hashed cleanup prefix until the late-upload sweep.
  -- A completed delete may race an already submitted, timed-out PUT.
  local recheck=now+3600000
  local root=get('root')
  redis.call('UNLINK',queue,meta)
  redis.call('HSET',meta,'published',body,'cursor',cursor,'retired',reason,
    'root',root,'expires',expires,'recheckAt',recheck)
  redis.call('ZADD',expiry,redis.call('SCARD',events)>0 and now or recheck,op)
else
  redis.call('SADD',events,cursor)
  redis.call('HSET',meta,'published',body,'cursor',cursor)
  redis.call('HINCRBY',meta,'publicationRevision',1)
  if action=='quarantine' then
    -- Never discard disputed bytes as successfully archived. Isolate only
    -- this operation and allow its normal retention cleanup to reclaim it.
    redis.call('HSET',meta,'blocked',1,'loss',1,'bytes',0)
    -- They leave the shared quota at once, or one conflict could stop every
    -- other recording of this partition. A small allowance keeps them bounded.
    redis.call('HINCRBY',stats,'bytes',-consumed)
    if tonumber(redis.call('HGET',stats,'held') or 0)+consumed<=8388608 then
      redis.call('HSET',meta,'held',consumed)
      redis.call('HINCRBY',stats,'held',consumed)
    else redis.call('UNLINK',queue) end
    redis.call('HINCRBY',stats,'lost',1)
  else
    redis.call('HINCRBY',stats,'bytes',-consumed)
    redis.call('HINCRBY',meta,'bytes',-consumed)
    redis.call('LTRIM',queue,num('count'),-1)
    local sealed=get('batchSeal')~=''
    local queued=redis.call('LLEN',queue)>0 or (get('seal') and not sealed)
      or (sealed and get('signals') and get('signals')~=get('batchSignals'))
    if sealed then redis.call('HSET',meta,'final',1) end
    if queued then redis.call('ZADD',due,now,op) end
  end
  redis.call('HDEL',meta,'token','leaseUntil','count','batchBytes','batchLoss',
    'batchSeal','batchSignals','batchSummary','uploadEpoch','failures')
end
return 1
