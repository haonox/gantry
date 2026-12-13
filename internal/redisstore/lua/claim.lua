-- KEYS[#KEYS]: short-lived claim request marker. ARGV: token, lease ms, recovery cap, optional dead retention ms and count target.
-- Return {idle, wait ms, removed, prior dead count} or a delivery and both counts.
-- Maintenance is bounded to 32 items per index. No scan outside this script.
local token, ttl, cap = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local retention = tonumber(ARGV[4] or '0')
local max_dead = tonumber(ARGV[5] or '0')
assert(max_dead >= 0 and retention >= 0, 'invalid retention')
local now = now_ms()
local removed = 0
local dead_count = redis.call('ZCARD', dead)
local function result(id)
    return {id, redis.call('HGET', bodies, id), redis.call('HGET', generations, id),
            redis.call('HGET', deliveries, id), redis.call('HGET', recoveries, id),
            redis.call('HGET', tasks, id), redis.call('HGET', timeouts, id),
            redis.call('HGET', limits, id), redis.call('HGET', created, id), tostring(removed), tostring(dead_count)}
end
-- A transport replay of this exact request must never consume a second job.
local previous = redis.call('GET', KEYS[#KEYS])
if previous then
    local gen = redis.call('HGET', generations, previous)
    if gen and owns(previous, gen, token, now) == 'leased' then return result(previous) end
    return {'idle', '-1', '0', tostring(dead_count)}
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
    local exhausted = number(attempts, id) >= number(limits, id)
    local count = number(recoveries, id) + 1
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
    redis.call('HSET', recoveries, id, count)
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
local id = redis.call('LINDEX', ready, 0)
if not id then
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
assert(redis.call('HGET', phases, id) == 'ready' and redis.call('HEXISTS', bodies, id) == 1
    and redis.call('HEXISTS', tasks, id) == 1 and number(timeouts, id) > 0 and number(created, id) > 0
    and number(generations, id) > 0 and number(attempts, id) < number(limits, id)
    and number(deliveries, id) >= 0 and number(recoveries, id) >= 0, 'invalid ready job')
redis.call('LPOP', ready)
redis.call('ZADD', leases, now + ttl, id)
redis.call('HSET', owners, id, token)
transition(id, 'leased')
redis.call('HINCRBY', deliveries, id, 1)
redis.call('SET', KEYS[#KEYS], id, 'PX', math.max(60000, ttl))
return result(id)
