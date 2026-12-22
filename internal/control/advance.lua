-- KEYS are all in one deployment shard: tentative write, head, immutable
-- input identity, retry index, bounded command projection.
local mode = ARGV[1]
local prior, ref, binding = ARGV[2], ARGV[3], ARGV[4]
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local current = redis.call('HGET',KEYS[2],'head')
if mode=='release' then
  if not current or current~=prior then return 0 end
  redis.call('UNLINK',KEYS[5])
  redis.call('HSET',KEYS[2],'retired','1')
  return 1
end
local duplicate = redis.call('GET',KEYS[3])
if duplicate and duplicate~=binding then return -2 end
if mode=='prepare' then
  if duplicate then return 0 end
  local candidate = redis.call('GET',KEYS[6])
  if candidate and candidate~=binding then return -2 end
  if current and current~=prior then
    -- Failover may resurrect an older signed head after the host already
    -- discarded its ACKed outbox payload. Allow a tentative preparation
    -- only. Publish still requires the exact predecessor or PG restore.
    local revision = tonumber(redis.call('HGET',KEYS[2],'revision'))
    if not revision or tonumber(ARGV[7])<=revision then return -1 end
  end
  local existing = redis.call('GET',KEYS[1])
  if existing then
    if existing~=ARGV[5] then return -2 end
    return 0-redis.call('PEXPIRETIME',KEYS[1])
  end
  local deadline = now+tonumber(ARGV[6])
  -- Index before storing the preparation. The bounded poller can discard a
  -- missing member, but a live preparation must never lack a retry entry.
  redis.call('ZADD',KEYS[4],now+30000,KEYS[1])
  redis.call('PEXPIRE',KEYS[4],tonumber(ARGV[6])+60000)
  redis.call('SET',KEYS[6],binding,'PXAT',deadline)
  redis.call('SET',KEYS[1],ARGV[5],'PXAT',deadline)
  return deadline
end
local head, restore = ARGV[6],ARGV[7]=='1'
if current==head then
  if redis.call('HGET',KEYS[2],'receipt')~=ARGV[13] then return -2 end
  redis.call('ZREM',KEYS[4],KEYS[1])
  redis.call('UNLINK',KEYS[1])
  return 0
end
local v = tonumber(ARGV[8])
if current and current~=prior then
  local revision = tonumber(redis.call('HGET',KEYS[2],'revision'))
  if not restore or not revision or v<=revision then return -1 end
end
local prepared = redis.call('GET',KEYS[1])
if prepared and prepared~=ARGV[5] then return -2 end
if not prepared and not restore then return -3 end
local born = tonumber(redis.call('HGET',KEYS[2],'born') or now)
local deadline = math.min(born+tonumber(ARGV[11]),now+tonumber(ARGV[12]))
if deadline<=now then return -1 end
local seq, command = tonumber(ARGV[9]),ARGV[10]
if not current or current~=prior or ARGV[14]=='1' or seq>tonumber(ARGV[16])+1 then
  redis.call('UNLINK',KEYS[5])
end
if #command>0 and ARGV[14]~='1' then
  redis.call('HSET',KEYS[5],ARGV[9],command)
end
-- Private receipts advance the cursor even though their content stays in PG.
if seq>tonumber(ARGV[16]) and seq>tonumber(ARGV[15]) then
  redis.call('HDEL',KEYS[5],tostring(seq-tonumber(ARGV[15])))
end
redis.call('PEXPIREAT',KEYS[5],deadline)
redis.call('SET',KEYS[3],binding,'PXAT',deadline)
redis.call('UNLINK',KEYS[6])
-- The signed head is the visibility boundary. No new command is readable
-- before this write. A duplicate ACK must not refresh the idle timer.
redis.call('HSET',KEYS[2],'head',head,'born',born,'revision',ARGV[8],'retired',ARGV[14],'receipt',ARGV[13])
redis.call('PEXPIREAT',KEYS[2],deadline)
redis.call('ZREM',KEYS[4],KEYS[1])
redis.call('UNLINK',KEYS[1])
return 1
