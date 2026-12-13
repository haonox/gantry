-- ARGV: ID, generation, token. Return attempt, 0 for lost, -1 for conflict.
local id = ARGV[1]
local phase = owns(id, ARGV[2], ARGV[3], now_ms())
if not phase then return 0 end
assert(redis.call('HEXISTS', bodies, id) == 1, 'missing job body')
local attempt = number(attempts, id)
if phase == 'running' then return attempt end
if attempt >= number(limits, id) then return -1 end
-- Check the additional indexes before charging this attempt.
for _, key in ipairs({leased_index, running_index}) do
    local kind = redis.call('TYPE', key).ok
    assert(kind == 'none' or kind == 'hash', 'unexpected phase index type')
end
local granted = redis.call('HINCRBY', attempts, id, 1)
transition(id, 'running')
return granted
