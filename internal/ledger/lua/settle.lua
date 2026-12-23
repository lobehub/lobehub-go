-- id, token, epoch, nonce, result, event, delay, avoided release
local result = ARGV[5]
if get("settled") == ARGV[4] then return {"ok"} end
if not owned(ARGV[2], ARGV[3]) then return {"stale"} end
local phase = get("phase")
if result == "parked" and phase ~= "parking" or result == "finished" and phase ~= "sealed" then return {"stale"} end
set("settled", ARGV[4], "token", "", "leaseUntil", 0, "worker", "")
if result == "parked" then
  set("phase", "parked")
  if ARGV[6] ~= "" then announce(ARGV[6]) end
  if number("wake") > number("seen") then wake(now)
  elseif number("deadline") > 0 then wake(math.max(now, number("deadline")))
  else redis.call("ZREM", due, id) end
elseif result == "finished" then
  set("phase", "finished")
  redis.call("ZREM", due, id)
  redis.call("HDEL", index, id)
  redis.call("UNLINK", parts, inbox, steers)
  announce(ARGV[6])
else
  -- A draining owner names its release. For a while the turn prefers another.
  if ARGV[8] ~= "" then set("avoid", ARGV[8], "avoidUntil", now + ARGV[7] + 30000) end
  wake(now + ARGV[7])
end
return {"ok"}
