-- KEYS[1] = bucket key
-- ARGV[1] = capacity
-- ARGV[2] = refill_rate_per_sec
-- ARGV[3] = requested tokens
-- ARGV[4] = ttl_ms (minimum idle expiry; the real expiry is max(ttl, time-to-full))

local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local ttl       = tonumber(ARGV[4])

if not capacity or not rate or not requested or not ttl
   or capacity <= 0 or rate <= 0 or requested <= 0 or ttl <= 0 then
  return redis.error_reply("invalid policy")
end

local redis_time = redis.call("TIME")
local now = tonumber(redis_time[1]) * 1000
          + math.floor(tonumber(redis_time[2]) / 1000)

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

-- Never expire a bucket before it would have refilled to capacity: a missing
-- key is treated as a full bucket, so an early expiry would hand out free
-- tokens. ttl only acts as a floor.
local ms_to_full = math.ceil(((capacity - tokens) / rate) * 1000)
local expire_ms = math.max(ttl, ms_to_full)

redis.call("HSET", KEYS[1], "tokens", tokens, "ts", now)
-- Format as an integer so very large values are never sent as "1e+14".
redis.call("PEXPIRE", KEYS[1], string.format("%d", expire_ms))

return { allowed, math.floor(tokens), math.floor(retry_after_ms) }