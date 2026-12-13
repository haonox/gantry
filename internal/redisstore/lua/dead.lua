-- ARGV: page size (1..100). Rows: ID, JSON, generation, attempts, deliveries, recoveries, reason, failure ms.
local entries = redis.call('ZREVRANGE', dead, 0, tonumber(ARGV[1]) - 1, 'WITHSCORES')
local rows = {}
for i = 1, #entries, 2 do
    local id = entries[i]
    rows[#rows+1] = id
    for _, key in ipairs({bodies, generations, attempts, deliveries, recoveries, reasons}) do
        rows[#rows+1] = redis.call('HGET', key, id)
    end
    rows[#rows+1] = entries[i+1]
end
return rows
