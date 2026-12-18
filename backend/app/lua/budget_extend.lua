-- Atomic incremental reservation extension using Redis TIME.
-- KEYS[1] = budget:{<key_id>}:<period_id>
-- KEYS[2] = resv:{<key_id>}
-- KEYS[3] = resv_exp:{<key_id>}
-- ARGV[1] = req_id, ARGV[2] = extra_amount, ARGV[3] = ttl_ms
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- Reap expired reservations first
local expired = redis.call('ZRANGEBYSCORE', KEYS[3], 0, now, 'LIMIT', 0, 100)
for _, id in ipairs(expired) do
  local amt = tonumber(redis.call('HGET', KEYS[2], id) or '0')
  if amt > 0 then
    local cur_resv = tonumber(redis.call('HGET', KEYS[1], 'reserved') or '0')
    local dec = math.min(amt, cur_resv)
    if dec > 0 then
      redis.call('HINCRBY', KEYS[1], 'reserved', -dec)
    end
  end
  redis.call('HDEL', KEYS[2], id)
  redis.call('ZREM', KEYS[3], id)
end

-- If reservation is missing (expired/reaped), signal caller to terminate
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 0 then
  return {-2, 0}
end

local limit = tonumber(redis.call('HGET', KEYS[1], 'limit'))
if limit == nil then return {-1, 0} end

local spent    = tonumber(redis.call('HGET', KEYS[1], 'spent') or '0')
local reserved = tonumber(redis.call('HGET', KEYS[1], 'reserved') or '0')
local extra    = tonumber(ARGV[2])

if spent + reserved + extra > limit then
  return {0, limit - spent - reserved}
end

redis.call('HINCRBY', KEYS[1], 'reserved', extra)
redis.call('HINCRBY', KEYS[2], ARGV[1], extra)
redis.call('ZADD', KEYS[3], now + tonumber(ARGV[3]), ARGV[1])
return {1, limit - spent - reserved - extra}
