-- Redis-coordinated provider capacity gate (RPM, TPM, concurrency, AIMD factor) using TIME.
-- KEYS[1]=pgate:rpm:{p}  KEYS[2]=pgate:tpm:{p}  KEYS[3]=pgate:conc:{p}  KEYS[4]=pgate:cfg:{p}
-- ARGV[1]=op ('acquire' | 'release' | 'aimd_429' | 'aimd_ok')
-- ARGV[2]=req_id  ARGV[3]=tokens_est  ARGV[4]=conc_ttl_ms
local op  = ARGV[1]
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if op == 'release' then
  redis.call('HDEL', KEYS[3], ARGV[2])
  return {1, 0, 0, 0}
end

if op == 'aimd_429' then
  local cur = tonumber(redis.call('HGET', KEYS[4], 'aimd_pct') or '100')
  local nxt = math.max(10, math.floor(cur * 0.7))
  redis.call('HSET', KEYS[4], 'aimd_pct', nxt)
  return {1, nxt, 0, 0}
end

if op == 'aimd_ok' then
  local cur = tonumber(redis.call('HGET', KEYS[4], 'aimd_pct') or '100')
  local nxt = math.min(100, cur + 2)
  redis.call('HSET', KEYS[4], 'aimd_pct', nxt)
  return {1, nxt, 0, 0}
end

-- op == 'acquire'
local rpm_cap  = tonumber(redis.call('HGET', KEYS[4], 'rpm_limit') or '0')
local tpm_cap  = tonumber(redis.call('HGET', KEYS[4], 'tpm_limit') or '0')
local conc_cap = tonumber(redis.call('HGET', KEYS[4], 'max_concurrency') or '0')
local aimd_pct = tonumber(redis.call('HGET', KEYS[4], 'aimd_pct') or '100')

if rpm_cap <= 0 and tpm_cap <= 0 and conc_cap <= 0 then
  return {1, 0, 0, 0}
end

local window_ms = 60000
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window_ms)
redis.call('ZREMRANGEBYSCORE', KEYS[2], 0, now - window_ms)

-- Reap expired in-flight concurrency entries
local conc_entries = redis.call('HGETALL', KEYS[3])
local cur_conc = 0
for i = 1, #conc_entries, 2 do
  local cid = conc_entries[i]
  local exp = tonumber(conc_entries[i + 1] or '0')
  if exp <= now then
    redis.call('HDEL', KEYS[3], cid)
  else
    cur_conc = cur_conc + 1
  end
end

local cur_rpm = redis.call('ZCARD', KEYS[1])
local req_tok = tonumber(ARGV[3] or '0')
local conc_ttl = tonumber(ARGV[4] or '60000')

local eff_rpm = rpm_cap > 0 and math.max(1, math.floor(rpm_cap * aimd_pct / 100)) or 0
local eff_tpm = tpm_cap > 0 and math.max(1, math.floor(tpm_cap * aimd_pct / 100)) or 0
local eff_conc = conc_cap > 0 and math.max(1, math.floor(conc_cap * aimd_pct / 100)) or 0

if eff_rpm > 0 and cur_rpm >= eff_rpm then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local wait_ms = 250
  if #oldest >= 2 then
    wait_ms = math.max(50, tonumber(oldest[2]) + window_ms - now)
  end
  return {0, wait_ms, cur_conc, eff_rpm}
end

if eff_conc > 0 and cur_conc >= eff_conc then
  return {0, 100, cur_conc, eff_conc}
end

local cur_tpm = 0
if eff_tpm > 0 then
  local tpm_items = redis.call('ZRANGE', KEYS[2], 0, -1)
  for _, item in ipairs(tpm_items) do
    local sep = string.find(item, ':')
    if sep ~= nil then
      cur_tpm = cur_tpm + tonumber(string.sub(item, sep + 1) or '0')
    end
  end
  if cur_tpm + req_tok > eff_tpm then
    return {0, 250, cur_conc, eff_tpm}
  end
end

-- Admit
if eff_rpm > 0 then
  redis.call('ZADD', KEYS[1], now, ARGV[2])
  redis.call('PEXPIRE', KEYS[1], window_ms)
end
if eff_tpm > 0 then
  redis.call('ZADD', KEYS[2], now, ARGV[2] .. ':' .. tostring(req_tok))
  redis.call('PEXPIRE', KEYS[2], window_ms)
end
if eff_conc > 0 then
  redis.call('HSET', KEYS[3], ARGV[2], now + conc_ttl)
  redis.call('PEXPIRE', KEYS[3], conc_ttl)
end
return {1, cur_rpm + 1, cur_tpm + req_tok, cur_conc + 1}
