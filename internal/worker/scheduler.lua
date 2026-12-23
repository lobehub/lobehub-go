-- All keys belong to the same deployment partition. No active execution key
-- receives a TTL. The due score doubles as a recovery deadline for a live lease.
local turn, runnable, parts, commands = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local retire, scopes = KEYS[5], KEYS[6]
local op = ARGV[1]
local t = redis.call("TIME")
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local function get(field) return redis.call("HGET", turn, field) end
local function number(field) return tonumber(get(field) or "0") end
local function set(...) redis.call("HSET", turn, ...) end
local function due(ms) redis.call("ZADD", runnable, ms, get("member")) end
for i, expected in ipairs({"hash","zset","hash","hash","zset","hash"}) do
  local kind=redis.call('TYPE',KEYS[i]).ok
  if kind ~= 'none' and kind ~= expected then return {'corrupt'} end
end

if op == "start" then
  -- Admission digest binds the user input. A scanner can rebuild a newer
  -- authorized plan, but cannot replace one that has already started.
  if get("phase") then
    if get("generation") ~= ARGV[2] or get("digest") ~= ARGV[3] or
        get("member") ~= ARGV[4] or get("scope") ~= ARGV[10] then return {"conflict"} end
    return {"duplicate", 1}
  end
  if redis.call("ZCARD", runnable) >= tonumber(ARGV[7]) then return {"full"} end
  redis.call("HSET", commands, "n:1", ARGV[8], "t:1", now, ARGV[9], "1:"..ARGV[3])
  set("phase","queued","epoch",0,"leaseUntilMs",0,"acceptedSeq",1,"seenSeq",1,
      "generation",ARGV[2],"digest",ARGV[3],"member",ARGV[4],"scope",ARGV[10],"job",ARGV[5],
      "plan",ARGV[6],"revision",0,"createdAtMs",now)
  redis.call("HSET", scopes, ARGV[4], ARGV[10])
  redis.call("ZADD", runnable, now + (t[2] % 1000)/1000, ARGV[4])
  return {"ok", 1}
end

local phase = get("phase")
if not phase then
  if op=="claim" then
    redis.call("ZREM",runnable,ARGV[2])
    redis.call("HDEL",scopes,ARGV[2])
  elseif op~="inspect" and op~="append" and op~="wake" then
    -- A deleted Turn fences any delayed owner, including a retry of Park
    -- or Commit. Do not reconstruct execution data on the stale path.
    return {"stale"}
  end
  return {"missing"}
end

if op == "inspect" then
  local high = number("acceptedSeq")
  local reply = {"ok",phase,number("epoch"),number("generation"),high,number("leaseUntilMs"),
    get("workerId") or "",get("claimId") or "",get("commitId") or "",number("seenSeq"),
    get("digest") or "",ARGV[5]=="1" and get("plan") or "",0,number("stopSeq"),get("latestSwitch") or ""}
  local first = tonumber(ARGV[2])+1
  local last = math.min(high,first+tonumber(ARGV[3])-1)
  if ARGV[4] ~= "" then
    local prior = redis.call("HGET", commands, ARGV[4])
    if not prior then return reply end
    first=tonumber(string.match(prior, "^(%d+):"))
    last=first
    reply[13]=1
  end
  local bytes=0
  for i=first,last do
    local body=redis.call("HGET",commands,"n:"..i)
    if not body then return {"corrupt"} end
    bytes=bytes+string.len(body)
    if bytes > 8388608 and i > first then break end
    table.insert(reply,i)
    table.insert(reply,body)
    table.insert(reply,tonumber(redis.call("HGET",commands,"t:"..i)))
  end
  return reply
end

if op=="append" then
  if ARGV[2]~="0" and get("generation")~=ARGV[2] then return {"conflict"} end
  if ARGV[3]~="0" and (get("epoch")~=ARGV[3] or number("leaseUntilMs")<=now) then return {"stale"} end
  local prior=redis.call("HGET", commands, ARGV[4])
  local function conflict()
    if ARGV[9]~="" then
      -- Keep one disputed receipt alongside the immutable first result.
      -- Never advance the cursor or wake a parked owner on a conflict.
      redis.call("HSETNX",turn,"conflict:"..ARGV[10],ARGV[6])
    end
    return {"conflict"}
  end
  if ARGV[9]~="" then
    local receipt = redis.call("HGET",commands,ARGV[9])
    if receipt and prior and receipt~=prior then return conflict() end
    prior=receipt or prior
  end
  if prior then
    local seq,digest=string.match(prior,"^(%d+):(.+)$")
    if digest~=ARGV[5] then return conflict() end
    redis.call("HSET", commands, ARGV[4],prior)
    -- Recover a lost wake from the accepted Redis cursor, never the caller's
    -- retry flags. Already consumed results cannot reopen a later wait.
    if phase=="parked" and number("wakeSeq")>number("seenSeq") then due(now) end
    return {"duplicate",tonumber(seq),phase,number("generation")}
  end
  if phase=="committing" or phase=="notifying" or phase=="done" or phase=="rejected" then
    return {"sealed",number("acceptedSeq"),phase}
  end
  local nextSeq=number("acceptedSeq")+1
  redis.call("HSET",commands,"n:"..nextSeq,ARGV[6],"t:"..nextSeq,now,ARGV[4],nextSeq..":"..ARGV[5])
  if ARGV[9]~="" then redis.call("HSET", commands, ARGV[9],nextSeq..":"..ARGV[5]) end
  if ARGV[7]=="1" then
    set("wakeSeq",nextSeq)
    if phase=="parked" then due(now) end
  end
  if ARGV[8]=="stop" then set("stopSeq",nextSeq) end
  if ARGV[8]=="switch" then set("latestSwitch",ARGV[6]) end
  set("acceptedSeq",nextSeq)
  return {"ok",nextSeq,phase,number("generation")}
end

if op=="wake" then
  if get("generation")~=ARGV[2] or tonumber(ARGV[3])>number("acceptedSeq") then return {"conflict"} end
  if phase=="parked" and (number("wakeSeq")>number("seenSeq") or number("deadline")<=now) then due(now) end
  return {"ok",number("acceptedSeq")}
end

if op=="claim" then
  local score=redis.call("ZSCORE",runnable,ARGV[2])
  if not score or tonumber(score)>now+0.999 or number("leaseUntilMs")>now then return {"busy"} end
  if get("member")~=ARGV[2] or not get("job") or phase=="done" or phase=="rejected" then return {"corrupt"} end
  local claim=get("claimId")
  local epoch=number("epoch")
  if phase~="parking" and phase~="committing" and phase~="notifying" then
    claim=ARGV[3]
    epoch=epoch+1
    set("claimId",claim,"epoch",epoch,"phase","claim")
  end
  set("workerId",ARGV[4],"leaseToken",ARGV[5],"leaseUntilMs",now+ARGV[6])
  due(now+ARGV[6])
  return {"ok",get("job"),phase,epoch,claim,number("revision"),number("acceptedSeq"),number("retries"),now+ARGV[6]}
end

-- An expiring token also protects retries of immutable Park/Commit bytes.
-- These keep their original business epoch and ID after a lost response.
if get("leaseToken")~=ARGV[2] or get("epoch")~=ARGV[3] or number("leaseUntilMs")<=now then
  return {"stale"}
end
if op=="renew" then
  set("leaseUntilMs",now+ARGV[4])
  due(now+ARGV[4])
  return {"ok",number("acceptedSeq")}
end
if op=="retry" then
  set("leaseUntilMs",0,"leaseToken","","workerId","","retries",ARGV[5])
  due(now+ARGV[4])
  return {"ok"}
end
if op=="finish" then
  set("leaseUntilMs",0,"leaseToken","","workerId","")
  if ARGV[4]=="parked" and ARGV[5]=="" then
    set("phase","parked","job",ARGV[6])
    -- The marker belongs to this exact checkpoint. A fast wake can append
    -- more steps before the uploader observes this boundary.
    if ARGV[7] and ARGV[7]~="" then
      local meta,queue,stats=KEYS[7],KEYS[8],KEYS[9]
      local function stagePark()
        if redis.call("HEXISTS",meta,"root")==0 or redis.call("HEXISTS",meta,"retired")==1 or redis.call("HEXISTS",meta,"blocked")==1
          or tonumber(redis.call("HGET",meta,"received") or "0")==0 then return end
        local marker=string.char(3)..ARGV[7]
        if tonumber(redis.call("HGET",stats,"bytes") or "0")+string.len(marker)>67108864 then
          redis.call("HSET",meta,"loss",1)
          redis.call("HINCRBY",stats,"lost",1)
        else
          redis.call("RPUSH",queue,marker)
          redis.call("HINCRBY",stats,"bytes",#marker)
          redis.call("HINCRBY",meta,"bytes",#marker)
        end
        redis.call("ZADD",KEYS[10],"LT",now,get("member"))
      end
      if not pcall(stagePark) then redis.pcall("HSET",meta,"loss",1) end
    end
    if number("wakeSeq")>number("seenSeq") then due(now)
    elseif number("deadline")>now then due(number("deadline"))
    -- The host owns expiry. Avoid a tight loop if its scanner has not
    -- delivered the expiry command yet. Any real wake preempts this retry.
    else due(now+1000) end
  else
    redis.call("ZREM",runnable,get("member"))
    redis.call("HDEL",scopes,get("member"))
    if ARGV[5]=="" then redis.call("ZADD",retire,now+120000,get("member")) end
    set("phase", ARGV[5]=="" and "done" or "rejected","settledAtMs",now,"rejection",ARGV[5])
    -- Nobody continues a refused turn. Without a seal its recording would
    -- look active until it expires.
    if ARGV[8] and ARGV[8]~="" then
      local meta=KEYS[7]
      local function sealTrace()
        if redis.call("HEXISTS",meta,"root")==0 or redis.call("HEXISTS",meta,"retired")==1 or redis.call("HEXISTS",meta,"blocked")==1
          or redis.call("HSETNX",meta,"seal",ARGV[8])==0 then return end
        redis.call("HSET",meta,"sealSeq",ARGV[9],"epoch",ARGV[3])
        redis.call("ZADD",KEYS[10],"LT",now,get("member"))
      end
      if not pcall(sealTrace) then redis.pcall("HSET",meta,"loss",1) end
    end
  end
  return {"ok"}
end
if op=="quarantine" then
  redis.call("HSETNX",turn,"conflict:"..ARGV[4],ARGV[5])
  return {"ok"}
end
if op=="first" then
  if phase~="dispatched" or get("attempt:"..ARGV[4])~=ARGV[5] then return {"stale"} end
  redis.call("HSETNX",turn,"first:"..ARGV[4],now)
  return {"ok"}
end
if op=="reserve" then
  if phase~="running" and phase~="dispatched" then return {"stale"} end
  if number("stopSeq")>0 then return {"ahead"} end
  local prior=get(ARGV[4])
  if prior and prior~=ARGV[5] then return {"conflict"} end
  if not prior then set(ARGV[4],ARGV[5]) end
  return {"ok"}
end
if op=="save" then
  local revision=number("revision")
  local nextPhase=ARGV[5]
  -- The lease token matches, so an identical job is this save repeated after
  -- its reply was lost. Commands accepted since then do not undo it.
  if phase==nextPhase and revision==tonumber(ARGV[4])+(ARGV[14]~="" and 1 or 0) and get("job")==ARGV[7] then
    return {"ok",revision}
  end
  if revision~=tonumber(ARGV[4]) then return {"stale"} end
  if nextPhase=="parking" or nextPhase=="committing" or (nextPhase=="dispatched" and not get("attempt:"..ARGV[15])) then
    if number("acceptedSeq")~=tonumber(ARGV[6]) then return {"ahead"} end
  end
  if ARGV[15]~="" then
    local prior=get("attempt:"..ARGV[15])
    if prior and prior~=ARGV[16] then return {"conflict"} end
    set("attempt:"..ARGV[15],ARGV[16])
  end
  if ARGV[18]~="" then set("result:"..ARGV[17],ARGV[18]) end
  if ARGV[14]~="" then
    for i=23+3*tonumber(ARGV[21]),#ARGV,2 do redis.call("HSET",parts,ARGV[i],ARGV[i+1]) end
    redis.call("HSET",parts,"head",ARGV[14])
    revision=revision+1
  end
  if ARGV[13]~="" then set("plan",ARGV[13]) end
  -- A replacement can itself crash before saving the recovered prefix.
  -- Keep the sole draft through lease changes until this checkpoint.
  if nextPhase~="dispatched" and (phase=="claim" or phase=="dispatched") then
    redis.call("UNLINK",KEYS[13])
  end
  set("phase",nextPhase,"seenSeq",ARGV[6],"job",ARGV[7],"commitId",ARGV[8],"deadline",ARGV[9],
      "reason",ARGV[10],"summaryJson",ARGV[11],"traceSeq",ARGV[12],"retries",0,"revision",revision,
      "updatedAtMs",now)

  -- This append happens under the exact same lease and revision as the
  -- state change. Failures of the optional diagnostic sink are isolated.
  if ARGV[19]~="" then
    local meta, queue, stats, dueSet, expiry=KEYS[7],KEYS[8],KEYS[9],KEYS[10],KEYS[11]
    -- Beside each model step, freeze only the timing observations the trace
    -- reader may display. The host can retire :records before S3 is online.
    -- A missing, oversize or malformed record leaves a gap at this ordinal.
    local function timingFor(turnID, attempt)
      local key='model'..string.char(0)..attempt
      local n=redis.call('HSTRLEN',KEYS[12],key)
      if n==0 or n>65536 then return end
      local packed=redis.call('HGET',KEYS[12],key)
      local written,body=string.match(packed,'^%d+:(%d+):(.+)$')
      local m=cjson.decode(body)
      local function text(v,limit) return type(v)=='string' and #v>0 and #v<=limit end
      local function iso(v) return text(v,40) and string.match(v,'^%d%d%d%d%-%d%d%-%d%dT%d%d:%d%d:%d%d%.?%d*Z$') end
      local function positive(v) return type(v)=='number' and v>0 and v<1e14 and math.floor(v)==v end
      if m.turnId~=turnID or m.attemptId~=attempt or not text(m.model,1024) or not text(m.provider,1024)
        or not positive(m.epoch) or m.epoch>tonumber(ARGV[3]) or not positive(m.iterationNo)
        or (m.status~='dispatched' and m.status~='completed' and m.status~='failed' and m.status~='unknown')
        or (m.createdAt~=nil and not iso(m.createdAt)) then return end
      local row={attemptId=attempt, epoch=m.epoch, iterationNo=m.iterationNo, model=m.model, provider=m.provider, status=m.status}
      if m.createdAt then row.createdAt=m.createdAt else row.reservedAtMs=tonumber(written) end
      if iso(m.completedAt) then row.completedAt=m.completedAt end
      if type(m.timing)=='table' then
        local times={}
        for _,k in ipairs({'adapterReceivedAtMs','admittedAtMs','runtimeCalledAtMs','providerSentAtMs',
          'providerResponseAtMs','providerFirstEventAtMs','providerFirstOutputAtMs','providerCompletedAtMs',
          'firstUsefulAtMs','firstTextAtMs','lastUsefulAtMs','usageAtMs','streamEndedAtMs','evidenceReadyAtMs'}) do
          if positive(m.timing[k]) then times[k]=m.timing[k] end
        end
        if next(times) then row.timing=times end
      end
      return cjson.encode(row)
    end
    local function stage()
      local opID=get('member')
      local existing=redis.call('HGET',meta,'root')
      if tonumber(ARGV[20])<=now or redis.call('HEXISTS',meta,'retired')==1 or redis.call('HEXISTS',meta,'blocked')==1 then return end
      if existing and (existing~=ARGV[19] or redis.call('HGET',meta,'expires')~=ARGV[20]) then
        redis.call('HSET',meta,'loss',1)
        redis.call('HINCRBY',stats,'lost',1)
        return
      end
      redis.call('HSET',meta,'root',ARGV[19],'expires',ARGV[20],'epoch',ARGV[3])
      redis.call('ZADD',expiry,ARGV[20],opID)
      local used=tonumber(redis.call('HGET',stats,'bytes') or 0)
      local received=tonumber(redis.call('HGET',meta,'received') or 0)
      local stored,dropped=0,0
      local loss=ARGV[22]=='1'
      for i=23,22+3*tonumber(ARGV[21]),3 do
        local seq,record=tonumber(ARGV[i]),ARGV[i+1]
        if string.byte(record,1)==2 then
          redis.call('HSET',meta,'seal',string.sub(record,2),'summary',ARGV[11],'sealSeq',seq)
        elseif seq>received then
          if ARGV[i+2]~='' then
            local ok, timing=pcall(timingFor,opID,ARGV[i+2])
            if ok and timing and used+stored+#record+#timing+2<=67108864 then
              record=string.char(4)..timing..'\n'..record
            end
          end
          if seq~=received+1 or used+stored+#record>67108864 then
            loss=true
          end
          received=seq
          if used+stored+#record<=67108864 then
            redis.call('RPUSH',queue,record)
            stored=stored+#record
          else dropped=dropped+1 end
        end
      end
      local newLoss=loss and redis.call('HSETNX',meta,'loss',1)==1
      if newLoss and dropped==0 then dropped=1 end
      if dropped>0 then redis.call('HINCRBY',stats,'lost',dropped) end
      redis.call('HSET',meta,'received',received)
      local bytes=redis.call('HINCRBY',meta,'bytes',stored)
      redis.call('HINCRBY',stats,'bytes',stored)
      local count=redis.call('LLEN',queue)
      if count>0 or newLoss or redis.call('HEXISTS',meta,'seal')==1 then
        local at=now+9500
        if newLoss or nextPhase=='parking' or nextPhase=='notifying' or count>=64 or bytes>=1048576 then at=now end
        redis.call('ZADD',dueSet,'LT',at,opID)
      end
    end
    local ok=pcall(stage)
    if not ok then
      redis.pcall('HSET',meta,'loss',1)
      redis.pcall('HINCRBY',stats,'lost',1)
    end
  end
  return {"ok",revision}
end
return {"invalid"}
