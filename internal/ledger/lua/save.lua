-- id, token, epoch, nonce, rev, seen, current, phase, park, deadline, progress,
-- then five counted lists: fields and values, removed fields, adopted steers,
-- opened dispatches with their executor, events
if not owned(ARGV[2], ARGV[3]) then return {"stale"} end
local rev = number("rev")
-- The reply of this very save was lost.
if get("nonce") == ARGV[4] then return {"ok", rev} end
if rev ~= tonumber(ARGV[5]) then return {"stale"} end
-- A decision that a newer signal could change is taken again.
if ARGV[7] == "1" and number("accepted") ~= tonumber(ARGV[6]) then return {"ahead", number("accepted")} end
local at = 12
local function list()
  local first = at + 1
  at = first + tonumber(ARGV[at])
  return first, at - 1
end
local from, to = list()
for i = from, to, 2 do redis.call("HSET", parts, ARGV[i], ARGV[i + 1]) end
from, to = list()
for i = from, to do redis.call("HDEL", parts, ARGV[i]) end
from, to = list()
for i = from, to do
  local state = redis.call("HGET", steers, ARGV[i])
  if state and string.sub(state, 1, 1) == "p" then
    redis.call("HINCRBY", head, "waiting", -1)
    redis.call("HDEL", inbox, "n:" .. string.sub(state, 2))
  end
  redis.call("HSET", steers, ARGV[i], "adopted")
end
from, to = list()
for i = from, to, 2 do redis.call("HSET", inbox, "open:" .. ARGV[i], ARGV[i + 1]) end
from, to = list()
for i = from, to do announce(ARGV[i]) end
-- The saved state covers the signals it has seen. Waiting steers stay, their
-- text is still needed.
local seen = tonumber(ARGV[6])
local first = number("seen") + 1
if first <= seen then
  local waiting = {}
  for _, state in ipairs(redis.call("HVALS", steers)) do waiting[state] = true end
  for i = first, seen do
    if not waiting["p" .. i] then redis.call("HDEL", inbox, "n:" .. i) end
  end
end
rev = rev + 1
set("rev", rev, "nonce", ARGV[4], "seen", math.max(seen, first - 1))
if ARGV[8] ~= "" then set("phase", ARGV[8], "park", ARGV[9], "deadline", ARGV[10]) end
-- Lost workers only add up while no step completes in between.
if ARGV[11] == "1" then set("crashes", 0) end
return {"ok", rev}
