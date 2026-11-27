-- Refresh as_of_ms only when the online store is initialized (T5.7).
-- KEYS[1] = fs:meta, KEYS[2] = wm:{partition}
-- ARGV[1] = as_of_ms
-- Returns 1 when written, 0 when fs:meta is missing.

if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0
end
redis.call('HSET', KEYS[2], 'as_of_ms', ARGV[1])
return 1
