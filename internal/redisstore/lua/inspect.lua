-- ARGV: job ID. Never promote or recover a job during inspection.
local phase, task, gen, budget, granted, count, recovered, timeout, created, at = read_job(ARGV[1])
if not phase then return {'missing'} end
return {phase, task, gen, budget, granted, count, recovered, timeout, created, tostring(now_ms()), at}
