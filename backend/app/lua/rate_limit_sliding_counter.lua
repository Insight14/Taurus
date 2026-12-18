-- Sliding window counter rate limiter using Redis server TIME (for algorithm benchmark).
-- KEYS[1] = rlc:{<tier>:<identifier>} (hash storing current/prev bucket counts)
-- ARGV[1] = window_ms, ARGV[2] = limit
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local t      = redis.call('TIME')
local now    = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local bucket_id = math.floor(now / window)
local elapsed   = now % window
local weight    = (window - elapsed) / window

local cur_key  = tostring(bucket_id)
local prev_key = tostring(bucket_id - 1)
local cur_cnt  = tonumber(redis.call('HGET', KEYS[1], cur_key) or '0')
local prev_cnt = tonumber(redis.call('HGET', KEYS[1], prev_key) or '0')

local est = cur_cnt + (prev_cnt * weight)
if est < limit then
  redis.call('HINCRBY', KEYS[1], cur_key, 1)
  redis.call('PEXPIRE', KEYS[1], window * 2)
  local rem = math.max(0, math.floor(limit - est - 1))
  return {1, rem, 0, now}
else
  local retry_ms = math.max(1, window - elapsed)
  return {0, 0, retry_ms, now}
end
