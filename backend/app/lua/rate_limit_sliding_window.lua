-- Sliding window log rate limiter using Redis server TIME.
-- KEYS[1] = rl:{<tier>:<identifier>}
-- ARGV[1] = window_ms, ARGV[2] = limit, ARGV[3] = unique_request_id
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local t      = redis.call('TIME')
local now    = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
local count = redis.call('ZCARD', KEYS[1])

if count < limit then
  redis.call('ZADD', KEYS[1], now, ARGV[3])
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1, 0, now}
else
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local retry_ms = window
  if #oldest >= 2 then
    retry_ms = math.max(0, tonumber(oldest[2]) + window - now)
  end
  return {0, 0, retry_ms, now}
end
