-- ARGV: ID, replay|discard, expected generation. Return 1 if applied, 0 if not dead, -1 if stale.
local id, action = ARGV[1], ARGV[2]
if redis.call('HGET', phases, id) ~= 'dead' then return 0 end
if redis.call('HGET', generations, id) ~= ARGV[3] then return -1 end
validate_keys()
assert(redis.call('HEXISTS', bodies, id) == 1 and number(generations, id) > 0, 'invalid dead job')
assert(action == 'replay' or action == 'discard', 'invalid resolution')
assert(redis.call('ZREM', dead, id) == 1, 'missing dead index')
if action == 'replay' then
    redis.call('HINCRBY', generations, id, 1)
    for _, key in ipairs({attempts, recoveries, deferrals}) do redis.call('HSET', key, id, 0) end
    redis.call('HDEL', reasons, id)
    push_ready(id)
else
    forget(id)
end
return 1
