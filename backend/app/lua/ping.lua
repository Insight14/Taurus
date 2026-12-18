-- Health/clock check Lua script using Redis server TIME.
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
return {1, now_ms}
