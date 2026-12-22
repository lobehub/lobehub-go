-- Freeze exactly one immutable delivery attempt. A healthy uploader can be
-- replaced without mixing a later Park marker, summary or terminal signal
-- into the already allocated revision.
local meta,queue,stats,due,expiry,feed,events=unpack(KEYS)
local op,token,lease=unpack(ARGV)
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local function get(k) return redis.call('HGET',meta,k) end
local function num(k) return tonumber(get(k) or 0) end
if not get('root') then
  redis.call('ZREM',due,op)
  redis.call('ZREM',expiry,op)
  return {}
end
local stale=get('retired') or num('expires')<=now
if num('leaseUntil')>now then
  redis.call('ZADD',due,num('leaseUntil'),op)
  if stale then redis.call('ZADD',expiry,num('leaseUntil'),op) end
  return {}
end
local score=tonumber(redis.call('ZSCORE',due,op))
local retirement=tonumber(redis.call('ZSCORE',expiry,op))
if stale then
  if retirement and retirement>now and (not score or score>now) then return {} end
  if get('recheckAt') then
    -- Remove old feed entries in bounded chunks. Lookup has already
    -- substituted the tombstone for every previous revision.
    local ids=redis.call('SPOP',events,256)
    if #ids>0 then redis.call('XDEL',feed,unpack(ids)) end
    if redis.call('SCARD',events)>0 then
      redis.call('ZADD',expiry,now,op)
      return {}
    end
    if num('recheckAt')>now then
      redis.call('ZADD',expiry,num('recheckAt'),op)
      return {}
    end
  end
elseif not score or score>now or get('blocked') then
  if get('blocked') then redis.call('ZREM',due,op) end
  return {}
end
local untilMs=now+tonumber(lease)
redis.call('HSET',meta,'leaseUntil',untilMs,'token',token)
redis.call('ZADD',due,untilMs,op)
if stale then
  local reason=get('retired') or 'expired'
  redis.call('HSET',meta,'retired',reason)
  redis.call('ZADD',expiry,untilMs,op)
  if get('recheckAt') then return {'sweep',get('root'),reason,'',get('expires')} end
  return {'delete',get('root'),reason,get('published') or '',get('expires'),get('publicationRevision') or '0'}
end
if not get('count') then
  local count,bytes,parked=0,0,false
  for index=0,63 do
    -- Avoid materializing the whole queue when one step is already large.
    local record=redis.call('LINDEX',queue,index)
    if not record or (count>0 and bytes+#record>1048576) then break end
    count=count+1
    bytes=bytes+#record
    if string.byte(record,1)==3 then parked=true break end
  end
  local final=not parked and redis.call('LLEN',queue)==count and get('seal')
  if count==0 and not final and not get('loss') then
    redis.call('HDEL',meta,'token','leaseUntil')
    redis.call('ZREM',due,op)
    return {}
  end
  redis.call('HSET',meta,'count',count,'batchBytes',bytes,'uploadEpoch',get('epoch'),
    'batchLoss',get('loss') or '', 'batchSeal',final or '', 'batchSignals',final and get('signals') or '',
    'batchSummary',final and get('summary') or '')
end
local data={'publish',get('root'),get('uploadEpoch'),get('published') or '',get('expires'),
  get('batchLoss'),get('batchSeal'),get('batchSignals'),get('batchSummary') or ''}
if num('count')>0 then
  for _,v in ipairs(redis.call('LRANGE',queue,0,num('count')-1)) do table.insert(data,v) end
end
return data
