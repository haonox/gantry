-- KEYS[#KEYS]: receipt scoped to this credential.
-- ARGV: ID, generation, token, action, delay ms, reason, fingerprint, receipt TTL ms, read-only (0/1).
-- Return {committed|duplicate, state, due ms} or {lost|conflict|unknown}.
local id, action, delay, reason = ARGV[1], ARGV[4], tonumber(ARGV[5]), ARGV[6]
local receipt, digest = KEYS[#KEYS], ARGV[7]
local prior = redis.call('HMGET', receipt, 'digest', 'state', 'due')
if prior[1] then
    if prior[1] ~= digest then return {'conflict'} end
    return {'duplicate', prior[2], prior[3]}
end
if ARGV[9] == '1' then return {'unknown'} end
if redis.call('HEXISTS', bodies, id) == 0 then
    assert(redis.call('HEXISTS', phases, id) == 0, 'missing job body')
    return {'unknown'}
end
local now = now_ms()
local phase = owns(id, ARGV[2], ARGV[3], now)
if not phase then return {'lost'} end

validate_keys()
-- Decide the actual outcome before revoking ownership.
local state, due = nil, 0
if action == 'ack' and phase == 'running' then
    state = 'completed'
elseif action == 'release' and phase == 'leased' then
    state = 'ready'
elseif action == 'archive' then
    state = 'dead'
elseif action == 'retry' and phase == 'running' then
    state = number(attempts, id) >= number(limits, id) and 'dead' or 'retrying'
elseif action == 'defer' and phase == 'leased' then
    local count = number(deferrals, id) + 1
    local first = count == 1 and now or number(first_defer, id)
    state = (count >= 3 or now - first >= 60000) and 'dead' or 'retrying'
else
    return {'conflict'}
end

if state == 'completed' then
    terminal(id, now)
    forget(id)
elseif state == 'ready' then
    push_ready(id, now)
elseif state == 'dead' then
    archive(id, now, reason)
else
    due = now + delay
    redis.call('HSET', reasons, id, reason)
    schedule(id, due, 'retrying')
end
if action == 'defer' then
    redis.call('HINCRBY', deferrals, id, 1)
    redis.call('HSETNX', first_defer, id, now)
end
unclaim(id)
redis.call('HSET', receipt, 'digest', digest, 'state', state, 'due', due, 'at', now)
redis.call('PEXPIRE', receipt, ARGV[8])
return {'committed', state, tostring(due)}
