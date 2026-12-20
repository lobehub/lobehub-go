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
local revision = tonumber(ARGV[5])
local previous = tonumber(redis.call('HGET', KEYS[2], 'revision') or '0')
if previous == revision then
  if redis.call('HGET', KEYS[2], 'head') ~= ARGV[6] then return -1 end
  return 0
end
if previous > revision or (previous + 1 ~= revision and ARGV[4] ~= 'restore') then return -1 end
redis.call('SET', KEYS[1], candidate, 'EX', ttl)
-- All reads see either the previous revision or the complete new one.
-- Only the delta and changed run(s) cross the network on normal writes.
for i = 7, #ARGV, 2 do redis.call('HSET', KEYS[2], ARGV[i], ARGV[i+1]) end
redis.call('HSET', KEYS[2], 'revision', ARGV[5], 'head', ARGV[6])
redis.call('EXPIRE', KEYS[2], ttl)
return 1
