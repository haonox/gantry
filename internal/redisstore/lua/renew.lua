-- ARGV: lease ms followed by 1..64 triples of ID, generation, token.
-- Return one 1 (renewed) or 0 (lost) per input in the same order.
local ttl = tonumber(ARGV[1])
assert(ttl and ttl > 0 and #ARGV >= 4 and #ARGV <= 193 and (#ARGV - 1) % 3 == 0, 'invalid renewal batch')
local now = now_ms()
local result, updates = {}, {}
-- Validate the entire snapshot before modifying any expiry.
for i = 2, #ARGV, 3 do
    local id = ARGV[i]
    if owns(id, ARGV[i+1], ARGV[i+2], now) then
        result[#result+1] = 1
        if now + ttl > tonumber(redis.call('ZSCORE', leases, id)) then
            updates[#updates+1] = now + ttl
            updates[#updates+1] = id
        end
    else
        result[#result+1] = 0
    end
end
if #updates > 0 then redis.call('ZADD', leases, unpack(updates)) end
return result
