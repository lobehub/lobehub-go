-- id: the source is deleted. The snapshot is written first, then the recording
-- goes.
if not has("about") or has("retired") then return 0 end
set("retired", 1)
seal()
if complete() then redis.call("ZADD", expiry, now, id) end
return 1
