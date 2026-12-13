-- Read-only snapshot of one queue. No ARGV, maintenance, scans or payloads.
-- Return Redis time, six phase counts, two overdue counts, and timestamps
-- for the ready head, earliest delayed job and oldest dead job (all in ms).
validate_keys()
local now = now_ms()
local ready_n = redis.call('LLEN', ready)
local scheduled = redis.call('HLEN', scheduled_index)
local retrying = redis.call('HLEN', retry_index)
local leased = redis.call('HLEN', leased_index)
local running = redis.call('HLEN', running_index)
local dead_n = redis.call('ZCARD', dead)
local delayed_n = redis.call('ZCARD', delayed)
local active = redis.call('ZCARD', leases)
assert(ready_n == redis.call('HLEN', ready_since) and
       scheduled + retrying == delayed_n and leased + running == active,
       'incomplete queue indexes: drain older v3 jobs or check queue integrity')
assert(active == redis.call('HLEN', owners) and
       ready_n + delayed_n + active + dead_n == redis.call('HLEN', phases) and
       redis.call('HLEN', phases) == redis.call('HLEN', bodies), 'inconsistent queue counts')
local head = redis.call('LINDEX', ready, 0)
local function earliest(key)
    local row = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    return tonumber(row[2]) or 0
end
return {now, ready_n, scheduled, retrying, leased, running, dead_n,
        redis.call('ZCOUNT', delayed, '-inf', now), redis.call('ZCOUNT', leases, '-inf', now),
        head and number(ready_since, head) or 0, earliest(delayed), earliest(dead)}
