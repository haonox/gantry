-- Validate the per-job indexes shared by inspection and cancellation.
-- Reading a single job never scans the ready list or fetches its payload.
local function read_job(id)
    local phase = redis.call('HGET', phases, id)
    local gen = redis.call('HGET', generations, id)
    local body = redis.call('HEXISTS', bodies, id) == 1
    local due = redis.call('ZSCORE', delayed, id)
    local expiry = redis.call('ZSCORE', leases, id)
    local failed = redis.call('ZSCORE', dead, id)
    local active = phase == 'leased' or phase == 'running'
    assert((due ~= false) == (phase == 'scheduled' or phase == 'retrying')
           and (expiry ~= false) == active and (failed ~= false) == (phase == 'dead')
           and (redis.call('HEXISTS', owners, id) == 1) == active, 'inconsistent job indexes')
    for name, key in pairs(by_phase) do
        assert((redis.call('HEXISTS', key, id) == 1) == (phase == name), 'inconsistent job phase')
    end

    local raw, budget, granted, count, recovered = unpack(redis.call('HMGET', metadata,
        attributes..id, limits..id, attempts..id, deliveries..id, recoveries..id))
    if not phase then
        assert(not body and not gen and not raw and not budget and not granted and not count
               and not recovered, 'missing job phase')
        return nil
    end
    assert((by_phase[phase] or phase == 'dead') and body and gen and budget and granted
           and count and recovered, 'invalid job metadata')
    local task, timeout, created = decode_attributes(raw)
    local at = due or expiry or failed or redis.call('HGET', ready_since, id)
    return phase, task, gen, budget, granted, count, recovered, timeout, created, at
end
