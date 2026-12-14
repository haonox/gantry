-- KEYS[27..28]: legacy v4 Hash (read only), compact v4 receipt (String).
-- ARGV: ID, generation, token, action, delay ms, reason, fingerprint, receipt TTL ms, read-only (0/1).
-- Return {committed|duplicate, state, due ms} or {lost|conflict|unknown}.
local id, action, delay, reason = ARGV[1], ARGV[4], tonumber(ARGV[5]), ARGV[6]
local legacy, receipt, digest = KEYS[27], KEYS[28], ARGV[7]
local codes = {completed='C', ready='R', retrying='T', dead='D'}

-- Check the entire record before interpreting it as evidence. In particular,
-- a malformed value must never authorize another attempt at settlement.
local function prior(saved, state, at, due)
    assert(saved and #saved == 32 and state and codes[state] and
           at and #at <= 15 and string.match(at, '^[1-9]%d*$') and due and
           ((state == 'retrying' and #due <= 15 and string.match(due, '^[1-9]%d*$')) or
            (state ~= 'retrying' and due == '0')), 'invalid receipt')
    if saved ~= digest then return {'conflict'} end
    return {'duplicate', state, due}
end

-- The first 32 bytes are an opaque digest. Only the two timestamps use
-- a delimiter. The TTL belongs to the first commit and never slides.
local raw = redis.call('GET', receipt)
if raw then
    local states = {C='completed', R='ready', T='retrying', D='dead'}
    local at, due = string.match(string.sub(raw, 34), '^(%d+):(%d+)$')
    return prior(string.sub(raw, 1, 32), states[string.sub(raw, 33, 33)], at, due)
end
if redis.call('HLEN', legacy) > 0 then
    return prior(unpack(redis.call('HMGET', legacy, 'digest', 'state', 'at', 'due')))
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
if redis.acl_check_cmd then
    assert(redis.acl_check_cmd('SET', receipt, 'v', 'PX', ARGV[8]), 'receipt SET denied')
end
-- Decide the actual outcome before revoking ownership.
local state, due = nil, 0
if action == 'ack' and phase == 'running' then
    state = 'completed'
elseif action == 'release' and phase == 'leased' then
    state = 'ready'
elseif action == 'archive' then
    state = 'dead'
elseif action == 'retry' and phase == 'running' then
    state = number(metadata, attempts..id) >= number(metadata, limits..id) and 'dead' or 'retrying'
elseif action == 'defer' and phase == 'leased' then
    local count = number(metadata, deferrals..id) + 1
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
    redis.call('HINCRBY', metadata, deferrals..id, 1)
    redis.call('HSETNX', first_defer, id, now)
end
unclaim(id)
local value = digest .. codes[state] .. now .. ':' .. due
redis.call('SET', receipt, value, 'PX', ARGV[8])
return {'committed', state, tostring(due)}
