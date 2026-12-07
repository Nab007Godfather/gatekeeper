package bucket

import (
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
)

const denyShards = 64

// DenyCache remembers recent denials so repeated requests for a throttled key
// are rejected locally, without a Redis round trip.
//
// It never denies a request that Redis would have allowed. A denial of cost n
// is cached until sentAt + retryAfter, where:
//   - sentAt is read before the Redis call, so it is no later than the moment
//     Redis evaluated the bucket;
//   - retryAfter is the script's wait in nanoseconds, truncated to an integer
//     when Redis converts the Lua number, so it is no longer than the real wait.
//
// Hence the entry expires no later than the moment n tokens could exist.
// Tokens taken by other nodes in the meantime only push that moment later, so
// the guarantee holds across the whole cluster. Requests with a smaller cost,
// or a different policy, always go to Redis.
type DenyCache struct {
	shards   [denyShards]denyShard
	perShard int
	now      func() time.Time
}

type denyShard struct {
	mu sync.Mutex
	m  map[string]denyEntry
}

type denyEntry struct {
	until     time.Time
	cost      int64
	remaining int64
	policy    Policy
}

// NewDenyCache returns a cache holding at most maxEntries keys, or nil
// (caching disabled) when maxEntries <= 0. A nil *DenyCache is valid to use.
func NewDenyCache(maxEntries int) *DenyCache {
	if maxEntries <= 0 {
		return nil
	}
	per := (maxEntries + denyShards - 1) / denyShards
	c := &DenyCache{perShard: per, now: time.Now}
	for i := range c.shards {
		c.shards[i].m = make(map[string]denyEntry)
	}
	return c
}

func (c *DenyCache) shard(key string) *denyShard {
	return &c.shards[xxhash.Sum64String(key)%denyShards]
}

// Now reads the cache's clock (time.Now for a nil cache). Callers must take
// the sentAt passed to Store from here so expiry is measured on one clock.
func (c *DenyCache) Now() time.Time {
	if c == nil {
		return time.Now()
	}
	return c.now()
}

// Check returns a cached denial for key if one is still valid.
func (c *DenyCache) Check(key string, p Policy, n int64) (Result, bool) {
	if c == nil {
		return Result{}, false
	}
	sh := c.shard(key)
	sh.mu.Lock()
	e, ok := sh.m[key]
	if !ok {
		sh.mu.Unlock()
		return Result{}, false
	}
	now := c.now()
	if !now.Before(e.until) {
		delete(sh.m, key)
		sh.mu.Unlock()
		return Result{}, false
	}
	sh.mu.Unlock()
	if e.policy != p || n < e.cost {
		return Result{}, false
	}
	res := newResult(false, e.remaining, e.until.Sub(now))
	res.Cached = true
	return res, true
}

// Store records a denial returned by Redis for a request sent at sentAt.
func (c *DenyCache) Store(key string, p Policy, n int64, sentAt time.Time, res Result) {
	if c == nil || res.Allowed || res.RetryAfter <= 0 {
		return
	}
	e := denyEntry{until: sentAt.Add(res.RetryAfter), cost: n, remaining: res.Remaining, policy: p}
	sh := c.shard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if _, exists := sh.m[key]; !exists && len(sh.m) >= c.perShard {
		now := c.now()
		for k, old := range sh.m {
			if !now.Before(old.until) {
				delete(sh.m, k)
			}
		}
		if len(sh.m) >= c.perShard {
			return // full of live entries: skip caching rather than grow
		}
	}
	sh.m[key] = e
}

// Len returns the number of cached entries (including not-yet-swept expired ones).
func (c *DenyCache) Len() int {
	if c == nil {
		return 0
	}
	n := 0
	for i := range c.shards {
		c.shards[i].mu.Lock()
		n += len(c.shards[i].m)
		c.shards[i].mu.Unlock()
	}
	return n
}
