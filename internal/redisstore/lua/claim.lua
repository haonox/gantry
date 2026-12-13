-- KEYS[#KEYS]: short-lived claim request marker. ARGV: token, lease ms, recovery cap.
-- Return nil or {id, body, generation, delivery count, recovery count, task, timeout ns, max, created ms}.
local token, ttl, cap = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local now = now_ms()
local function result(id)
    return {id, redis.call('HGET', bodies, id), redis.call('HGET', generations, id),
            redis.call('HGET', deliveries, id), redis.call('HGET', recoveries, id),
            redis.call('HGET', tasks, id), redis.call('HGET', timeouts, id),
            redis.call('HGET', limits, id), redis.call('HGET', created, id)}
end
-- A transport replay of this exact request must never consume a second job.
local previous = redis.call('GET', KEYS[#KEYS])
if previous then
    local gen = redis.call('HGET', generations, previous)
    if gen and owns(previous, gen, token, now) == 'leased' then return result(previous) end
    return nil
end

validate_keys()
cleanup(now)
-- Recover and promote at most 32 each. No scan outside this script.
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
        push_ready(id)
    end
    redis.call('HSET', recoveries, id, count)
    unclaim(id)
end
for _, id in ipairs(redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, 32)) do
    local phase = redis.call('HGET', phases, id)
    assert(phase == 'scheduled' or phase == 'retrying', 'invalid delayed phase')
    assert(redis.call('HEXISTS', bodies, id) == 1, 'missing delayed body')
    redis.call('ZREM', delayed, id)
    push_ready(id)
end

-- Validate before popping so a broken head entry is visible to operators.
local id = redis.call('LINDEX', ready, 0)
if not id then return nil end
assert(redis.call('HGET', phases, id) == 'ready' and redis.call('HEXISTS', bodies, id) == 1
    and redis.call('HEXISTS', tasks, id) == 1 and number(timeouts, id) > 0 and number(created, id) > 0
    and number(generations, id) > 0 and number(attempts, id) < number(limits, id)
    and number(deliveries, id) >= 0 and number(recoveries, id) >= 0, 'invalid ready job')
redis.call('LPOP', ready)
redis.call('ZADD', leases, now + ttl, id)
redis.call('HSET', owners, id, token)
redis.call('HSET', phases, id, 'leased')
redis.call('HINCRBY', deliveries, id, 1)
redis.call('SET', KEYS[#KEYS], id, 'PX', math.max(60000, ttl))
return result(id)
