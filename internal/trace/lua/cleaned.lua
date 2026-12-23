-- id, token, action
if get("token") ~= ARGV[2] or number("leaseUntil") <= now then return 0 end
redis.call("HDEL", record, "token", "leaseUntil", "again", "failures")
redis.call("ZREM", due, id)
if ARGV[3] == "delete" then
  redis.call("HINCRBY", stats, "bytes", -number("bytes"))
  redis.call("UNLINK", queue)
  redis.call("HDEL", record, "bytes", "steps", "published", "revision")
  -- An upload that timed out can still arrive. Look once more.
  set("recheckAt", now + 3600000)
  redis.call("ZADD", expiry, now + 3600000, id)
else
  redis.call("ZREM", expiry, id)
  -- A result that comes even later still finds the snapshot for a while.
  redis.call("PEXPIRE", record, 86400000)
end
return 1
