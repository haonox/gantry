-- ARGV: candidate ID, JSON, max attempts, delay ms, task, timeout ns,
-- optional binary scope and request fingerprint, terminal window ms.
local id, body, max, delay = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
local task, timeout, scope, digest, window = unpack(ARGV, 5)
assert(tonumber(max) > 0 and delay >= 0 and task ~= '' and tonumber(timeout) > 0, 'invalid policy')
validate_keys()
local now = now_ms()
if scope ~= '' then
    assert(#scope == 32 and #digest == 32 and tonumber(window) > 0, 'invalid identity')
    local original = bound(scope, now)
    if original then
        if redis.call('HGET', digests, scope) ~= digest then return {'conflict'} end
        return {'existing', original}
    end
end
if redis.call('HEXISTS', bodies, id) == 1 then return {'collision'} end
cleanup(now)
if scope ~= '' then
    redis.call('HSET', scopes, id, scope)
    redis.call('HSET', fingerprints, id, digest)
    redis.call('HSET', windows, id, window)
    bind(scope, id, digest)
end
redis.call('HSET', bodies, id, body)
redis.call('HSET', tasks, id, task)
redis.call('HSET', timeouts, id, timeout)
redis.call('HSET', created, id, now)
redis.call('HSET', limits, id, max)
redis.call('HSET', generations, id, 1)
for _, key in ipairs({attempts, deliveries, recoveries, deferrals}) do
    redis.call('HSET', key, id, 0)
end
if delay > 0 then
    schedule(id, now + delay, 'scheduled')
else
    push_ready(id, now)
end
return {'created', id}
