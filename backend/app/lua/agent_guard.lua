-- Atomic agent run guard, rolling fingerprint loop breaker, and circuit breaker using Redis TIME.
-- KEYS[1] = run:{<run_id>}  KEYS[2] = run_fps:{<run_id>}  KEYS[3] = run_vel:{<run_id>}
-- ARGV[1] = op ('check' | 'settle' | 'reset')
-- For 'check':
--   ARGV[2]=req_id  ARGV[3]=fingerprint  ARGV[4]=est_tokens  ARGV[5]=est_cost_micro
--   ARGV[6]=window_size  ARGV[7]=repeat_threshold  ARGV[8]=cooldown_ms
--   ARGV[9]=max_calls  ARGV[10]=max_tokens  ARGV[11]=max_usd_micro
--   ARGV[12]=max_duration_ms  ARGV[13]=max_velocity_usd_micro_per_min  ARGV[14]=ttl_s
-- Return codes:
--   {1, breaker_state_num} -> allowed (0=CLOSED, 1=OPEN, 2=HALF_OPEN)
--   {0, code_num, breaker_state_num} -> blocked:
--     code_num: 1=loop_open, 2=loop_tripped_now, 3=max_calls, 4=max_tokens, 5=max_usd, 6=max_duration, 7=max_velocity, 8=half_open_busy
local op  = ARGV[1]
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if op == 'reset' then
  redis.call('HSET', KEYS[1], 'breaker_state', 'CLOSED', 'half_open_probe', '0', 'trip_reason', '')
  redis.call('DEL', KEYS[2])
  return {1, 0}
end

if op == 'settle' then
  local actual_tokens = tonumber(ARGV[2] or '0')
  local actual_cost   = tonumber(ARGV[3] or '0')
  local req_id        = ARGV[4] or ''
  local ttl_s         = tonumber(ARGV[5] or '3600')
  if actual_tokens > 0 then
    redis.call('HINCRBY', KEYS[1], 'tokens', actual_tokens)
  end
  if actual_cost > 0 then
    redis.call('HINCRBY', KEYS[1], 'cost_usd_micro', actual_cost)
    redis.call('ZADD', KEYS[3], now, req_id .. ':' .. tostring(actual_cost))
    redis.call('EXPIRE', KEYS[3], ttl_s)
  end
  if redis.call('HGET', KEYS[1], 'breaker_state') == 'HALF_OPEN' then
    redis.call('HSET', KEYS[1], 'breaker_state', 'CLOSED', 'half_open_probe', '0')
  end
  redis.call('EXPIRE', KEYS[1], ttl_s)
  return {1, 0}
end

-- op == 'check'
local fp          = ARGV[3]
local est_tokens  = tonumber(ARGV[4] or '0')
local est_cost    = tonumber(ARGV[5] or '0')
local win_size    = tonumber(ARGV[6] or '10')
local rep_thresh  = tonumber(ARGV[7] or '3')
local cooldown_ms = tonumber(ARGV[8] or '30000')
local max_calls   = tonumber(ARGV[9] or '0')
local max_tokens  = tonumber(ARGV[10] or '0')
local max_usd     = tonumber(ARGV[11] or '0')
local max_dur_ms  = tonumber(ARGV[12] or '0')
local max_vel     = tonumber(ARGV[13] or '0')
local ttl_s       = tonumber(ARGV[14] or '3600')

if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('HSET', KEYS[1],
    'started_ms', tostring(now),
    'calls', '0',
    'tokens', '0',
    'cost_usd_micro', '0',
    'breaker_state', 'CLOSED',
    'opened_at_ms', '0',
    'half_open_probe', '0',
    'trips', '0',
    'trip_reason', ''
  )
end
redis.call('EXPIRE', KEYS[1], ttl_s)

local state = redis.call('HGET', KEYS[1], 'breaker_state') or 'CLOSED'
if state == 'OPEN' then
  local opened_at = tonumber(redis.call('HGET', KEYS[1], 'opened_at_ms') or '0')
  if (now - opened_at) < cooldown_ms then
    return {0, 1, 1}
  end
  redis.call('HSET', KEYS[1], 'breaker_state', 'HALF_OPEN', 'half_open_probe', '1')
  state = 'HALF_OPEN'
elseif state == 'HALF_OPEN' then
  local probing = tonumber(redis.call('HGET', KEYS[1], 'half_open_probe') or '0')
  if probing == 1 then
    return {0, 8, 2}
  end
  redis.call('HSET', KEYS[1], 'half_open_probe', '1')
end

local started_ms = tonumber(redis.call('HGET', KEYS[1], 'started_ms') or tostring(now))
local calls      = tonumber(redis.call('HGET', KEYS[1], 'calls') or '0')
local tokens     = tonumber(redis.call('HGET', KEYS[1], 'tokens') or '0')
local cost       = tonumber(redis.call('HGET', KEYS[1], 'cost_usd_micro') or '0')

if max_dur_ms > 0 and (now - started_ms) > max_dur_ms then
  redis.call('HSET', KEYS[1], 'trip_reason', 'max_run_duration_ms')
  return {0, 6, state == 'HALF_OPEN' and 2 or 0}
end
if max_calls > 0 and calls >= max_calls then
  redis.call('HSET', KEYS[1], 'trip_reason', 'max_run_calls')
  return {0, 3, state == 'HALF_OPEN' and 2 or 0}
end
if max_tokens > 0 and (tokens + est_tokens) > max_tokens then
  redis.call('HSET', KEYS[1], 'trip_reason', 'max_run_tokens')
  return {0, 4, state == 'HALF_OPEN' and 2 or 0}
end
if max_usd > 0 and (cost + est_cost) > max_usd then
  redis.call('HSET', KEYS[1], 'trip_reason', 'max_run_usd_micro')
  return {0, 5, state == 'HALF_OPEN' and 2 or 0}
end

if max_vel > 0 then
  redis.call('ZREMRANGEBYSCORE', KEYS[3], 0, now - 60000)
  local vel_items = redis.call('ZRANGE', KEYS[3], 0, -1)
  local recent_cost = 0
  for _, item in ipairs(vel_items) do
    local sep = string.find(item, ':')
    if sep ~= nil then
      recent_cost = recent_cost + tonumber(string.sub(item, sep + 1) or '0')
    end
  end
  if (recent_cost + est_cost) > max_vel then
    redis.call('HSET', KEYS[1], 'trip_reason', 'max_spend_velocity')
    return {0, 7, state == 'HALF_OPEN' and 2 or 0}
  end
end

-- Rolling fingerprint loop detection
if fp ~= '' and rep_thresh > 0 then
  if state == 'HALF_OPEN' then
    -- On half-open probe, if fp matches the last fingerprint, re-open immediately
    local existing = redis.call('LRANGE', KEYS[2], 0, -1)
    local matches = 0
    for _, prev in ipairs(existing) do
      if prev == fp then matches = matches + 1 end
    end
    if matches >= 1 then
      redis.call('HSET', KEYS[1], 'breaker_state', 'OPEN', 'opened_at_ms', tostring(now), 'half_open_probe', '0', 'trip_reason', 'agent_loop_detected')
      redis.call('HINCRBY', KEYS[1], 'trips', 1)
      return {0, 2, 1}
    end
  end

  redis.call('RPUSH', KEYS[2], fp)
  if win_size > 0 then
    redis.call('LTRIM', KEYS[2], -win_size, -1)
  end
  redis.call('EXPIRE', KEYS[2], ttl_s)

  local fps = redis.call('LRANGE', KEYS[2], 0, -1)
  local count = 0
  for _, item in ipairs(fps) do
    if item == fp then count = count + 1 end
  end
  if count >= rep_thresh then
    redis.call('HSET', KEYS[1], 'breaker_state', 'OPEN', 'opened_at_ms', tostring(now), 'half_open_probe', '0', 'trip_reason', 'agent_loop_detected')
    redis.call('HINCRBY', KEYS[1], 'trips', 1)
    return {0, 2, 1}
  end
end

redis.call('HINCRBY', KEYS[1], 'calls', 1)
return {1, state == 'HALF_OPEN' and 2 or 0}
