-- KEYS[#KEYS]: one request marker, distinct from legacy single-ID markers.
-- ARGV: lease ms, recovery cap, retention ms, dead count target, 1..32 tokens.
-- Reply: {idle, wait ms, removed, prior dead count} or
-- {claimed, count, removed, prior dead count, {delivery fields..., slot}...}.
-- Maintenance runs once per call, with its own bound of 32 per index.
local ttl, cap = tonumber(ARGV[1]), tonumber(ARGV[2])
local retention, max_dead = tonumber(ARGV[3]), tonumber(ARGV[4])
local limit = #ARGV - 4
assert(ttl > 0 and cap > 0 and max_dead >= 0 and retention >= 0 and limit >= 1 and limit <= 32,
       'invalid claim arguments')
local tokens = {}
for i = 1, limit do
    local token = ARGV[4+i]
    assert(token ~= '' and not tokens[token], 'invalid claim token')
    tokens[token] = true
end
local now = now_ms()
local removed = 0
local dead_count = redis.call('ZCARD', dead)
-- Validate the same snapshot that we return. HINCRBY requires canonical
-- decimal integers. Check delivery overflow before removing the ready head.
local function counter(value)
    return value and (value == '0' or string.match(value, '^[1-9]%d*$')) and
           (#value < 19 or (#value == 19 and value <= '9223372036854775807'))
end

local function delivery(id, slot)
    local gen = redis.call('HGET', generations, id)
    local raw, limit, attempt, count, recovered, deferred = unpack(redis.call('HMGET', metadata,
        attributes..id, limits..id, attempts..id, deliveries..id, recoveries..id, deferrals..id))
    local task, timeout, created = decode_attributes(raw)
    local body = redis.call('HGET', bodies, id)
    assert(body and counter(gen) and gen ~= '0' and counter(limit) and tonumber(limit) <= 2147483647
           and counter(attempt) and tonumber(attempt) < tonumber(limit) and counter(count)
           and counter(recovered) and counter(deferred), 'invalid delivery metadata')
    return {id, body, gen, count, recovered, task, timeout, limit, created, tostring(slot)}
end

-- Preserve the original token position even after another member is started,
-- released or reclaimed. Never fill gaps with new jobs or repeat maintenance.
local previous = redis.call('GET', KEYS[#KEYS])
if previous then
    local ids = cmsgpack.unpack(previous)
    assert(#ids > 0 and #ids <= limit, 'invalid claim marker')
    local reply = {'claimed', '0', '0', tostring(dead_count)}
    for i, id in ipairs(ids) do
        local gen = redis.call('HGET', generations, id)
        if gen and owns(id, gen, ARGV[4+i], now) == 'leased' then
            reply[#reply+1] = delivery(id, i)
        end
    end
    if #reply == 4 then return {'idle', '-1', '0', tostring(dead_count)} end
    reply[2] = tostring(#reply - 4)
    return reply
end

validate_keys()
cleanup(now)
-- Selection and deletion run in the same script. A replayed generation
-- cannot match a stale scan. Discard never shortens an idempotency window.
local excess = max_dead > 0 and math.max(0, dead_count - max_dead) or 0
local expired = retention > 0 and redis.call('ZCOUNT', dead, '-inf', now - retention) or 0
-- Both rules remove a prefix of the same ordered index. Share one batch.
local purge = math.max(excess, expired)
if purge > 0 then
    for _, id in ipairs(redis.call('ZRANGE', dead, 0, math.min(32, purge) - 1)) do
        assert(redis.call('HGET', phases, id) == 'dead' and number(generations, id) > 0, 'invalid dead job')
        redis.call('ZREM', dead, id)
        forget(id)
        removed = removed + 1
    end
end
for _, id in ipairs(redis.call('ZRANGEBYSCORE', leases, '-inf', now, 'LIMIT', 0, 32)) do
    local phase = redis.call('HGET', phases, id)
    assert(phase == 'leased' or phase == 'running', 'invalid expired phase')
    assert(redis.call('HEXISTS', bodies, id) == 1 and redis.call('HEXISTS', owners, id) == 1,
        'invalid expired delivery')
    local exhausted = number(metadata, attempts..id) >= number(metadata, limits..id)
    local count = number(metadata, recoveries..id) + 1
    if exhausted then
        archive(id, now, 'lease expired')
    elseif count >= cap then
        archive(id, now, 'recovery exhausted')
    elseif phase == 'running' then
        -- Recovery shares the retry index. The expired lease already supplied a wait.
        schedule(id, now, 'retrying')
    else
        push_ready(id, now)
    end
    redis.call('HSET', metadata, recoveries..id, count)
    unclaim(id)
end
for _, id in ipairs(redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, 32)) do
    local phase = redis.call('HGET', phases, id)
    assert(phase == 'scheduled' or phase == 'retrying', 'invalid delayed phase')
    assert(redis.call('HEXISTS', bodies, id) == 1, 'missing delayed body')
    redis.call('ZREM', delayed, id)
    push_ready(id, now)
end

-- Validate before popping so a broken head entry is visible to operators.
local candidates = redis.call('LRANGE', ready, 0, limit - 1)
if #candidates == 0 then
    local wait = -1
    local function consider(key, offset)
        local row = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
        if #row > 0 then
            local delta = math.max(0, tonumber(row[2]) + offset - now)
            if wait < 0 or delta < wait then wait = delta end
        end
    end
    consider(delayed, 0)
    consider(leases, 0)
    if retention > 0 then consider(dead, retention) end
    if purge > removed then wait = 0 end
    return {'idle', tostring(wait), tostring(removed), tostring(dead_count)}
end

-- Validate the entire selected prefix before mutating any of its grants.
-- A single large head must still make progress. Never skip a large sibling.
local reply = {'claimed', '0', tostring(removed), tostring(dead_count)}
local ids, seen, bytes = {}, {}, 0
for i, id in ipairs(candidates) do
    if i > 1 and bytes + redis.call('HSTRLEN', bodies, id) > 1048576 then break end
    assert(id ~= '' and not seen[id] and redis.call('HGET', phases, id) == 'ready', 'invalid ready member')
    assert(not redis.call('HGET', owners, id) and not redis.call('ZSCORE', leases, id), 'already leased')
    local row = delivery(id, i)
    assert(row[4] ~= '9223372036854775807', 'delivery count exhausted')
    bytes = bytes + #row[2]
    seen[id], ids[i], reply[4+i] = true, id, row
end
local marker = cmsgpack.pack(ids)
reply[2] = tostring(#ids)
redis.call('LTRIM', ready, #ids, -1)
for i, id in ipairs(ids) do
    redis.call('ZADD', leases, now + ttl, id)
    redis.call('HSET', owners, id, ARGV[4+i])
    transition(id, 'leased')
    redis.call('HINCRBY', metadata, deliveries..id, 1)
    -- Preserve int64 precision across the Lua boundary.
    reply[4+i][4] = redis.call('HGET', metadata, deliveries..id)
end
redis.call('SET', KEYS[#KEYS], marker, 'PX', math.max(60000, ttl))
return reply
