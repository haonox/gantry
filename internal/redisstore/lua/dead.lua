-- ARGV: page size (1..100). Rows: ID, JSON, generation, attempts, deliveries, recoveries, reason, failure ms, task, previous error/attempts/recoveries/failure ms.
local entries = redis.call('ZREVRANGE', dead, 0, tonumber(ARGV[1]) - 1, 'WITHSCORES')
local rows = {}
for i = 1, #entries, 2 do
    local id = entries[i]
    rows[#rows+1] = id
    rows[#rows+1] = redis.call('HGET', bodies, id)
    rows[#rows+1] = redis.call('HGET', generations, id)
    for _, tag in ipairs({attempts, deliveries, recoveries}) do
        rows[#rows+1] = redis.call('HGET', metadata, tag..id)
    end
    rows[#rows+1] = redis.call('HGET', reasons, id)
    rows[#rows+1] = entries[i+1]
    rows[#rows+1] = decode_attributes(redis.call('HGET', metadata, attributes..id))
    rows[#rows+1] = redis.call('HGET', previous_errors, id) or ''
    for _, key in ipairs({previous_attempts, previous_recoveries, previous_failures}) do
        rows[#rows+1] = redis.call('HGET', key, id) or '0'
    end
end
return rows
