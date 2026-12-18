-- Atomic, idempotent budget reconciliation.
-- KEYS[1] = budget:{<key_id>}:<period_id>
-- KEYS[2] = resv:{<key_id>}
-- KEYS[3] = resv_exp:{<key_id>}
-- KEYS[4] = settled:{<key_id>}
-- ARGV[1] = req_id, ARGV[2] = actual_amount, ARGV[3] = settled_ttl_s
local actual       = tonumber(ARGV[2])
local settled_ttl  = tonumber(ARGV[3] or '86400')

-- Idempotency check across all settled requests (even if reservation expired earlier)
if redis.call('SISMEMBER', KEYS[4], ARGV[1]) == 1 then
  return {3, 0}
end

redis.call('SADD', KEYS[4], ARGV[1])
redis.call('EXPIRE', KEYS[4], settled_ttl)

if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then
  local reserved_amt = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or '0')
  local cur_resv     = tonumber(redis.call('HGET', KEYS[1], 'reserved') or '0')
  local dec          = math.min(reserved_amt, cur_resv)
  if dec > 0 then
    redis.call('HINCRBY', KEYS[1], 'reserved', -dec)
  end
  redis.call('HINCRBY', KEYS[1], 'spent', actual)
  redis.call('HDEL', KEYS[2], ARGV[1])
  redis.call('ZREM', KEYS[3], ARGV[1])
  return {1, reserved_amt - actual}
else
  redis.call('HINCRBY', KEYS[1], 'spent', actual)
  return {2, 0}
end
