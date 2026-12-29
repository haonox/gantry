-- KEYS[27]: receipt per queue, generation and ID. ARGV: ID, generation,
-- receipt TTL ms, optional lease token for a read-only revocation check.
local id, receipt = ARGV[1], KEYS[27]
local prior = redis.call('GET', receipt)
if prior then
    assert(prior == 'C' or (#prior == 41 and string.match(prior, '^L%x+$')), 'invalid cancel receipt')
end
if ARGV[4] then
    return prior == 'L' .. redis.sha1hex(ARGV[4]) and 1 or 0
end

assert(tonumber(ARGV[3]) and tonumber(ARGV[3]) > 0, 'invalid cancel receipt TTL')
local phase, _, gen = read_job(id)
if not phase then return prior and 1 or 0 end
if gen ~= ARGV[2] or phase == 'running' or phase == 'dead' then return -1 end
assert(not prior, 'live job with cancel receipt')
validate_keys()

-- A Lua error does not roll back earlier writes. Check the terminal binding
-- and permissions before removing the job from its primary index.
local scope = redis.call('HGET', scopes, id)
local digest = redis.call('HGET', fingerprints, id)
if scope then
    assert(#scope == 32 and digest and #digest == 32 and number(windows, id) > 0 and
           redis.call('HGET', bindings, scope) == id and redis.call('HGET', digests, scope) == digest
           and not redis.call('ZSCORE', expirations, scope .. id), 'invalid active binding')
else
    assert(not digest and redis.call('HEXISTS', windows, id) == 0, 'missing scope')
end
local value = 'C'
if phase == 'leased' then
    local token = redis.call('HGET', owners, id)
    assert(token and token ~= '', 'missing lease token')
    value = 'L' .. redis.sha1hex(token)
end
if redis.acl_check_cmd then
    assert(redis.acl_check_cmd('SET', receipt, value, 'PX', ARGV[3]), 'cancel receipt SET denied')
    assert(redis.acl_check_cmd('HDEL', by_phase[phase], id), 'phase cleanup denied')
    for i = 5, 18 do
        assert(redis.acl_check_cmd('HDEL', KEYS[i], id), 'job cleanup denied')
    end
    if scope then
        assert(redis.acl_check_cmd('ZADD', expirations, 0, scope .. id), 'binding expiry denied')
    end
end

local now = now_ms()
if phase == 'ready' then
    assert(redis.call('LLEN', ready) == redis.call('HLEN', ready_since), 'inconsistent ready count')
    assert(redis.call('LREM', ready, 1, id) == 1, 'missing ready member')
elseif phase == 'leased' then
    redis.call('ZREM', leases, id)
else
    redis.call('ZREM', delayed, id)
end
terminal(id, now)
forget(id)
redis.call('SET', receipt, value, 'PX', ARGV[3])
return 1
