-- KEYS[1] = bucket key
-- ARGV[1] = capacity
-- ARGV[2] = refill_rate_per_sec
-- ARGV[3] = requested tokens
-- ARGV[4] = ttl_ms
-- ARGV[5] = now_ms  (caller's clock, Unix ms)

local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local ttl       = tonumber(ARGV[4])
local now       = tonumber(ARGV[5])

if not capacity or not rate or not requested or not now
   or capacity <= 0 or rate <= 0 or requested <= 0 then
  return redis.error_reply("invalid policy")
end

local data = redis.call("HMGET", KEYS[1], "tokens", "ts")
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  local missing = requested - tokens
  retry_after_ms = math.ceil((missing / rate) * 1000)
end

redis.call("HMSET", KEYS[1], "tokens", tokens, "ts", now)
redis.call("PEXPIRE", KEYS[1], ttl)

return { allowed, math.floor(tokens), math.floor(retry_after_ms) }