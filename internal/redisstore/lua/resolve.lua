-- ARGV: ID, replay|discard, expected generation. -1 stale, -2 key reassigned.
local id, action = ARGV[1], ARGV[2]
if redis.call('HGET', phases, id) ~= 'dead' then return 0 end
if redis.call('HGET', generations, id) ~= ARGV[3] then return -1 end
validate_keys()
local failed = redis.call('ZSCORE', dead, id)
assert(failed and redis.call('HEXISTS', bodies, id) == 1 and number(generations, id) > 0, 'invalid dead job')
assert(action == 'replay' or action == 'discard', 'invalid resolution')
if action == 'replay' then
    local reason = redis.call('HGET', reasons, id)
    local started, recovered = number(metadata, attempts..id), number(metadata, recoveries..id)
    assert(reason, 'missing dead reason')
    local scope = redis.call('HGET', scopes, id)
    if scope then
        local owner = bound(scope, now_ms())
        if owner and owner ~= id then return -2 end
        local digest = redis.call('HGET', fingerprints, id)
        assert(#scope == 32 and digest and #digest == 32 and number(windows, id) > 0, 'invalid identity')
        bind(scope, id, digest)
    end
    redis.call('HSET', previous_errors, id, reason)
    redis.call('HSET', previous_attempts, id, started)
    redis.call('HSET', previous_recoveries, id, recovered)
    redis.call('HSET', previous_failures, id, failed)
    redis.call('HINCRBY', generations, id, 1)
    redis.call('HSET', metadata, attempts..id, 0, recoveries..id, 0, deferrals..id, 0)
    redis.call('HDEL', reasons, id)
    redis.call('HDEL', first_defer, id)
    push_ready(id, now_ms())
else
    forget(id)
end
redis.call('ZREM', dead, id)
return 1
