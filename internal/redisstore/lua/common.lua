-- Shared KEYS[1..33] in the order declared by New. Hashes 5..25 use job IDs.
local ready, delayed, leases, dead, bodies, limits, generations, attempts,
      deliveries, recoveries, owners, phases, reasons, deferrals,
      tasks, timeouts, created, first_defer, previous_errors, scopes, fingerprints, windows,
      previous_attempts, previous_recoveries, previous_failures, bindings, digests, expirations,
      ready_since, scheduled_index, retry_index, leased_index, running_index = unpack(KEYS)

-- Check physical types before a multi-key transition. Redis does not roll
-- back earlier commands when a script encounters WRONGTYPE.
local function validate_keys()
    for i = 1, 33 do
        local expected = i == 1 and 'list' or ((i <= 4 or i == 28) and 'zset' or 'hash')
        local actual = redis.call('TYPE', KEYS[i]).ok
        assert(actual == 'none' or actual == expected, 'unexpected queue key type')
    end
end

local function now_ms()
    local t = redis.call('TIME')
    return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function number(key, id)
    local n = tonumber(redis.call('HGET', key, id))
    assert(n and n >= 0 and n == math.floor(n), 'invalid counter')
    return n
end

local function owns(id, gen, token, now)
    if redis.call('HGET', generations, id) ~= gen or
        redis.call('HGET', owners, id) ~= token then return false end
    local deadline = redis.call('ZSCORE', leases, id)
    if not deadline or tonumber(deadline) <= now then return false end
    local phase = redis.call('HGET', phases, id)
    assert(phase == 'leased' or phase == 'running', 'invalid lease phase')
    return phase
end

local function unclaim(id)
    redis.call('ZREM', leases, id)
    redis.call('HDEL', owners, id)
end

-- One small field per non-dead job. Separate hash lengths give constant
-- time phase counts even when two phases share a primary sorted set.
local by_phase = {ready=ready_since, scheduled=scheduled_index, retrying=retry_index,
                  leased=leased_index, running=running_index}
local function transition(id, phase, now)
    local prior = by_phase[redis.call('HGET', phases, id)]
    if prior then redis.call('HDEL', prior, id) end
    if phase then
        if by_phase[phase] then redis.call('HSET', by_phase[phase], id, now or 1) end
        redis.call('HSET', phases, id, phase)
    end
end

local function forget(id)
    transition(id, nil)
    for i = 5, 25 do redis.call('HDEL', KEYS[i], id) end
end

local function push_ready(id, now)
    transition(id, 'ready', now)
    redis.call('RPUSH', ready, id)
end

-- Only terminal jobs have an expiry. Each member names the exact binding
-- (32 binary bytes of scope followed by job ID), including after body deletion.
local function bound(scope, now)
    local id = redis.call('HGET', bindings, scope)
    if not id then return false end
    local until_ms = redis.call('ZSCORE', expirations, scope .. id)
    if until_ms and tonumber(until_ms) <= now then return false end
    return id
end

local function cleanup(now)
    for _, member in ipairs(redis.call('ZRANGEBYSCORE', expirations, '-inf', now, 'LIMIT', 0, 32)) do
        local scope, id = string.sub(member, 1, 32), string.sub(member, 33)
        if redis.call('HGET', bindings, scope) == id then
            redis.call('HDEL', bindings, scope)
            redis.call('HDEL', digests, scope)
        end
        redis.call('ZREM', expirations, member)
    end
end

local function bind(scope, id, digest)
    redis.call('HSET', bindings, scope, id)
    redis.call('HSET', digests, scope, digest)
    redis.call('ZREM', expirations, scope .. id)
end

local function terminal(id, now)
    local scope = redis.call('HGET', scopes, id)
    if scope then
        assert(redis.call('HGET', bindings, scope) == id, 'missing active binding')
        redis.call('ZADD', expirations, now + number(windows, id), scope .. id)
    end
end

local function archive(id, now, reason)
    terminal(id, now)
    transition(id, 'dead')
    redis.call('HSET', reasons, id, reason)
    redis.call('ZADD', dead, now, id)
end

local function schedule(id, due, phase)
    transition(id, phase)
    redis.call('ZADD', delayed, due, id)
end
