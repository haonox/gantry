-- ARGV: ID, immutable JSON, attempt limit, delay ms. Return 1 or 0 on duplicate.
local id, body, max, delay = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
assert(tonumber(max) > 0 and delay >= 0, 'invalid policy')
validate_keys()
if redis.call('HEXISTS', bodies, id) == 1 then return 0 end
redis.call('HSET', bodies, id, body)
redis.call('HSET', limits, id, max)
redis.call('HSET', generations, id, 1)
for _, key in ipairs({attempts, deliveries, recoveries, deferrals}) do
    redis.call('HSET', key, id, 0)
end
if delay > 0 then
    schedule(id, now_ms() + delay, 'scheduled')
else
    push_ready(id)
end
return 1
