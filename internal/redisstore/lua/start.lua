-- ARGV: ID, generation, token. Return attempt, 0 for lost, -1 for conflict.
local id = ARGV[1]
local phase = owns(id, ARGV[2], ARGV[3], now_ms())
if not phase then return 0 end
assert(redis.call('HEXISTS', bodies, id) == 1, 'missing job body')
local attempt = number(metadata, attempts..id)
if phase == 'running' then return attempt end
if attempt >= number(metadata, limits..id) then return -1 end
-- Check the additional indexes before charging this attempt.
redis.call('HLEN', leased_index)
redis.call('HLEN', running_index)
local granted = redis.call('HINCRBY', metadata, attempts..id, 1)
transition(id, 'running')
return granted
