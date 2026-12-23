-- id, token, lease: claims the final write
if not has("about") or not has("end") or complete() then
  redis.call("ZREM", ended, id)
  redis.call("ZREM", final, id)
  return {}
end
if (score(final) or now + 1) > now then return {} end
if number("writeUntil") > now then
  redis.call("ZADD", final, get("writeUntil"), id)
  return {}
end
-- The first one waits for the last segment.
if not has("written") and not has("closed") then
  redis.call("ZADD", due, "NX", now, id)
  redis.call("ZADD", final, now + 2000, id)
  return {}
end
set("writer", ARGV[2], "writeUntil", now + ARGV[3])
redis.call("ZADD", final, now + ARGV[3], id)
local out = {get("about"), get("published") or "", get("end"), get("endedAt"), get("received") or "0", tostring(now), has("written") and "1" or "", has("retired") and "1" or ""}
for i = 1, number("attached") do
  table.insert(out, get("event:" .. i))
  table.insert(out, get("result:" .. i))
end
return out
