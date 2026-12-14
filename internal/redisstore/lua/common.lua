-- Shared KEYS[1..26] in the order declared by New. Hashes 5..17 use job IDs.
local ready, delayed, leases, dead, bodies, owners, phases, reasons,
      first_defer, previous_errors, scopes, fingerprints, windows,
      previous_attempts, previous_recoveries, previous_failures, generations, metadata,
      bindings, digests, expirations,
      ready_since, scheduled_index, retry_index, leased_index, running_index = unpack(KEYS)

-- Each metadata field starts with one fixed byte followed by the full job ID.
-- Keep counters individually incrementable and nanosecond timeouts as strings.
local attributes, limits = 'p', 'l'
local attempts, deliveries, recoveries, deferrals = 'a', 'd', 'r', 'f'

-- Typed cardinality reads accept absent keys and raise WRONGTYPE otherwise.
-- Validate the entire schema before any mutation (including cleanup). Integer
-- replies avoid constructing and decoding a Lua status table per TYPE call.
local function validate_keys()
    redis.call('LLEN', ready)
    redis.call('ZCARD', delayed)
    redis.call('ZCARD', leases)
    redis.call('ZCARD', dead)
    for i = 5, 20 do redis.call('HLEN', KEYS[i]) end
    redis.call('ZCARD', expirations)
    for i = 22, 26 do redis.call('HLEN', KEYS[i]) end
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

-- Only the first two separators are structural. Never convert timeout
-- nanoseconds to a Lua number: int64 values may exceed double precision.
local function decode_attributes(raw)
    assert(raw, 'missing job attributes')
    local created, timeout, task = string.match(raw, '^([1-9]%d*):([1-9]%d*):(.+)$')
    assert(task and #created <= 15 and (#timeout < 19 or
           (#timeout == 19 and timeout <= '9223372036854775807')), 'invalid job attributes')
    return task, timeout, created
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
    redis.call('HDEL', metadata, attributes..id, limits..id,
               attempts..id, deliveries..id, recoveries..id, deferrals..id)
    for i = 5, 17 do redis.call('HDEL', KEYS[i], id) end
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
