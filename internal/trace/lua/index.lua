-- id, token, hour. The hour is noted before its object exists. Otherwise a crash
-- in between leaves an object that no cleanup knows.
if get("writer") ~= ARGV[2] then return -1 end
if has("retired") then return 0 end
local hours = get("indexed") or ""
if not string.find(hours, ARGV[3], 1, true) then set("indexed", hours == "" and ARGV[3] or hours .. "," .. ARGV[3]) end
return 1
