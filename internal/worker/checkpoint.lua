-- KEYS[1] is a monotonically increasing fence for this turn. KEYS[2]
-- names an immutable epoch. Owner strings begin with a fixed width epoch,
-- so comparison does not lose precision in the Lua number type.
local lease = tonumber(ARGV[2])
local now = redis.call('TIME')
if lease <= now[1] * 1000 + math.floor(now[2] / 1000) then return -1 end
local owner = redis.call('GET', KEYS[1])
local candidate = ARGV[1]
if owner and owner ~= candidate and string.sub(owner, 1, 20) >= string.sub(candidate, 1, 20) then
  return -1
end
local ttl = tonumber(ARGV[3])
if ARGV[4] == 'freeze' then
  -- Freeze even an absent prior checkpoint. No stale writer can fill the
  -- hole after the importing owner has decided to stop.
  redis.call('SET', KEYS[1], candidate, 'EX', ttl)
  return 1
end
-- The owner fence outlives the data. Ordinary progress refreshes the
-- idle window but cannot extend the maximum lifetime of this generation.
local nowMs=now[1]*1000+math.floor(now[2]/1000)
local started=tonumber(ARGV[9])
if started==0 then started=nowMs end
local expires=math.min(nowMs+tonumber(ARGV[10]),started+ttl*1000)
if expires<=nowMs then return -1 end
local lastKey = #KEYS
local revision = tonumber(ARGV[5])
local previous = tonumber(redis.call('HGET', KEYS[2], 'revision') or '0')
if not previous or previous > revision then return -1 end
if previous == revision and redis.call('HGET', KEYS[2], 'head') ~= ARGV[6] then return -1 end
if ARGV[4] == 'restore' then
  -- A healthy owner with a verified local snapshot may replace a missing
  -- or older copy. Expiry, owner and revision checks above still apply.
  redis.call('UNLINK', KEYS[2])
elseif previous == revision then
  return 0
elseif ARGV[4] == 'adopt' then
  -- Keep the source until the host records the transfer receipt. A new
  -- owner dying before the receipt must not strand the next takeover.
  local source = KEYS[lastKey]
  lastKey = lastKey - 1
  if previous ~= 0 or revision ~= 1 or owner ~= candidate then return -2 end
  if redis.call('HLEN', source) ~= tonumber(ARGV[8]) or redis.call('HGET', source, 'head') ~= ARGV[#ARGV] then
    return -2
  end
  -- COPY is optional. Fall back to a fenced restore on older stores or
  -- ACLs that allow the checkpoint primitives without server-side copies.
  local ok, copied = pcall(redis.call, 'COPY', source, KEYS[2])
  if not ok or copied ~= 1 then return -2 end
elseif previous + 1 ~= revision or redis.call('HLEN', KEYS[2]) ~= tonumber(ARGV[8]) then
  -- Never append a suffix to a lost or truncated prefix.
  return -2
end
redis.call('SET', KEYS[1], candidate, 'EX', ttl)
-- All reads see either the previous revision or the complete new one.
-- Only the delta and changed iteration records cross the network on normal writes.
local businessEnd = tonumber(ARGV[7])
for i = 11, businessEnd, 2 do redis.call('HSET', KEYS[2], ARGV[i], ARGV[i+1]) end
redis.call('HSET', KEYS[2], 'revision', ARGV[5], 'head', ARGV[6])
redis.call('PEXPIREAT', KEYS[2], expires)
-- The diagnostic fallback has its own keys, budget and acknowledgements.
-- A missing backup does not invalidate a business transition. The normal
-- asynchronous sender still owns its durable local record.
if lastKey > 2 then
  local function backup()
    local size = tonumber(redis.call('GET', KEYS[4]) or '0')
    local due = now[1]*1000+math.floor(now[2]/1000)+30000
    local budget = tonumber(ARGV[businessEnd+1])
    for i=5,lastKey do
      local offset=businessEnd+2+(i-5)*2
      local member,body=ARGV[offset],ARGV[offset+1]
      if size+#body > budget or redis.call('ZCARD',KEYS[3]) >= 16384 then return false end
      if redis.call('ZADD',KEYS[3],'NX',due,member) == 1 then
        redis.call('EXPIRE',KEYS[3],ttl)
        size=redis.call('INCRBY',KEYS[4],#body)
        redis.call('EXPIRE',KEYS[4],ttl)
        redis.call('SET',KEYS[i],body,'EX',ttl)
      end
    end
    return true
  end
  local ok,saved=pcall(backup)
  if not ok or not saved then return 2 end
end
return 1
