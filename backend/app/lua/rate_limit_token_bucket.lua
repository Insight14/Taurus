-- Token bucket rate limiter using Redis server TIME (for algorithm benchmark).
-- KEYS[1] = rltb:{<tier>:<identifier>} (hash storing tokens and last_ms)
-- ARGV[1] = window_ms, ARGV[2] = limit (capacity and refill per window_ms)
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local t      = redis.call('TIME')
local now    = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local tokens  = tonumber(redis.call('HGET', KEYS[1], 'tokens'))
local last_ms = tonumber(redis.call('HGET', KEYS[1], 'last_ms'))

if tokens == nil or last_ms == nil then
  tokens = limit
  last_ms = now
else
  local elapsed = math.max(0, now - last_ms)
  local refill  = elapsed * (limit / window)
  tokens = math.min(limit, tokens + refill)
  last_ms = now
end

if tokens >= 1 then
  tokens = tokens - 1
  redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'last_ms', tostring(last_ms))
  redis.call('PEXPIRE', KEYS[1], window * 2)
  return {1, math.floor(tokens), 0, now}
else
  redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'last_ms', tostring(last_ms))
  redis.call('PEXPIRE', KEYS[1], window * 2)
  local needed = 1 - tokens
  local retry_ms = math.ceil(needed * (window / limit))
  return {0, 0, retry_ms, now}
end
