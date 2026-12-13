-- ARGV: ID, generation, token, lease ms. Return 1 for valid, 0 for lost.
local now = now_ms()
if not owns(ARGV[1], ARGV[2], ARGV[3], now) then return 0 end
local expiry = now + tonumber(ARGV[4])
if expiry > tonumber(redis.call('ZSCORE', leases, ARGV[1])) then
    redis.call('ZADD', leases, expiry, ARGV[1])
end
return 1
