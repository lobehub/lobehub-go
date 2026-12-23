-- id, token, how many late results are written, days
if get("writer") ~= ARGV[2] then return 0 end
redis.call("HDEL", record, "writer", "writeUntil", "writeFailures")
set("written", ARGV[3])
-- The days count from the end of the turn, and only once the snapshot exists.
if not has("purging") then
  local at = math.max(now, number("endedAt") + ARGV[4] * 86400000)
  set("expires", string.format("%.0f", at))
  redis.call("ZADD", expiry, has("retired") and now or at, id)
end
if number("attached") > tonumber(ARGV[3]) then
  redis.call("ZADD", final, now, id)
else
  redis.call("ZREM", ended, id)
  redis.call("ZREM", final, id)
end
return 1
