-- Token bucket implemented as GCRA (generic cell rate algorithm).
--
-- Instead of storing {tokens, last_refill} the bucket is a single integer:
-- the "theoretical arrival time" (TAT, Unix nanoseconds) at which the bucket
-- would be completely full again. This is mathematically the same token
-- bucket, but:
--   * one integer-encoded string per key instead of a 2-field hash (less memory)
--   * a denied request performs no write at all
--   * the key expires exactly when the bucket is full again, so an expired
--     key and a full bucket are the same thing (lossless garbage collection)
--
-- Precision: Lua numbers are doubles, which cannot represent a Unix time in
-- nanoseconds (~1.7e18) exactly. The TAT is therefore split into whole
-- seconds and a nanosecond remainder, and all arithmetic is done on the small
-- "backlog" (TAT - now), which is exact. The backlog is rounded up to a whole
-- nanosecond when stored, so the limiter can under-grant by < 1ns per
-- request and can never over-grant.
--
-- KEYS[1] = bucket key
-- ARGV[1] = capacity (tokens)
-- ARGV[2] = refill rate (tokens per second)
-- ARGV[3] = cost (tokens requested)
--
-- Returns {allowed (0|1), remaining tokens, retry_after (nanoseconds)}.

local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local cost     = tonumber(ARGV[3])

if not capacity or not rate or not cost
   or capacity <= 0 or rate <= 0 or cost <= 0 or cost > capacity then
  return redis.error_reply("invalid policy")
end

local t = redis.call("TIME")
local now_s  = tonumber(t[1])
local now_ns = tonumber(t[2]) * 1000     -- sub-second part, in ns

local interval = 1e9 / rate              -- ns to earn one token
local burst    = capacity * interval     -- ns to refill from empty

local backlog = 0                        -- how far TAT is ahead of now (ns)
local stored = redis.call("GET", KEYS[1])
if stored then
  local s  = tonumber(string.sub(stored, 1, -10))
  local ns = tonumber(string.sub(stored, -9))
  local b  = (s - now_s) * 1e9 + (ns - now_ns)
  if b > 0 then
    backlog = b
  end
end

local new_backlog = backlog + cost * interval
if new_backlog > burst then
  -- Denied: nothing is written. The integer conversion of the reply truncates
  -- retry_after, so callers may cache the denial for exactly that long
  -- without ever denying a request Redis would have allowed.
  return { 0, math.floor((burst - backlog) / interval), new_backlog - burst }
end

new_backlog = math.ceil(new_backlog)
local total = now_ns + new_backlog
local carry = math.floor(total / 1e9)
redis.call("SET", KEYS[1],
           string.format("%d%09d", now_s + carry, total - carry * 1e9),
           "PX", string.format("%d", math.ceil(new_backlog / 1e6)))

return { 1, math.floor((burst - new_backlog) / interval), 0 }
