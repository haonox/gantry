-- Shared KEYS[1..14] in the order declared by New. All fields are job IDs.
local ready, delayed, leases, dead, bodies, limits, generations, attempts,
      deliveries, recoveries, owners, phases, reasons, deferrals = unpack(KEYS)

-- Check physical types before a multi-key transition. Redis does not roll
-- back earlier commands when a script encounters WRONGTYPE.
local function validate_keys()
    for i = 1, 14 do
        local expected = i == 1 and 'list' or (i <= 4 and 'zset' or 'hash')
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

local function forget(id)
    for i = 5, 14 do redis.call('HDEL', KEYS[i], id) end
end

local function push_ready(id)
    redis.call('HSET', phases, id, 'ready')
    redis.call('RPUSH', ready, id)
end

local function archive(id, now, reason)
    redis.call('HSET', phases, id, 'dead')
    redis.call('HSET', reasons, id, reason)
    redis.call('ZADD', dead, now, id)
end

local function schedule(id, due, phase)
    redis.call('HSET', phases, id, phase)
    redis.call('ZADD', delayed, due, id)
end
