package bucket

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func TestDenyCacheBasics(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	c := NewDenyCache(1024)
	c.now = clk.Now
	p := Policy{Capacity: 10, RefillPerSec: 1}

	c.Store("k", p, 3, clk.t, newResult(false, 1, 2*time.Second))

	if res, ok := c.Check("k", p, 3); !ok || res.Allowed || !res.Cached || res.RetryAfter != 2*time.Second {
		t.Fatalf("same cost should hit: %+v %v", res, ok)
	}
	if _, ok := c.Check("k", p, 5); !ok {
		t.Fatal("higher cost should hit")
	}
	if _, ok := c.Check("k", p, 1); ok {
		t.Fatal("lower cost must go to Redis")
	}
	if _, ok := c.Check("k", Policy{Capacity: 20, RefillPerSec: 1}, 3); ok {
		t.Fatal("different policy must go to Redis")
	}
	clk.t = clk.t.Add(2 * time.Second)
	if _, ok := c.Check("k", p, 3); ok {
		t.Fatal("entry must expire at sentAt+retryAfter")
	}
	if c.Len() != 0 {
		t.Fatalf("expired entry not removed, len=%d", c.Len())
	}
}

func TestDenyCacheIsBounded(t *testing.T) {
	c := NewDenyCache(denyShards) // one entry per shard
	p := Policy{Capacity: 1, RefillPerSec: 1}
	for i := 0; i < 10_000; i++ {
		c.Store("key-"+string(rune('a'+i%26))+time.Duration(i).String(), p, 1, time.Now(), newResult(false, 0, time.Hour))
	}
	if n := c.Len(); n > denyShards {
		t.Fatalf("cache grew to %d entries, cap %d", n, denyShards)
	}
	var nilCache *DenyCache
	if _, ok := nilCache.Check("k", p, 1); ok || nilCache.Len() != 0 {
		t.Fatal("nil cache must be a no-op")
	}
}

func newShardedWithCache(t *testing.T, shards int, clk *fakeClock) (*ShardedLimiter, []*miniredis.Miniredis) {
	t.Helper()
	r := ring.New(50)
	limiters := map[string]*Limiter{}
	var mrs []*miniredis.Miniredis
	for i := 0; i < shards; i++ {
		mr := miniredis.RunT(t)
		mr.SetTime(clk.Now())
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		limiters[mr.Addr()] = New(rdb)
		r.Add(mr.Addr())
		mrs = append(mrs, mr)
	}
	s := NewSharded(r, limiters)
	s.Cache = NewDenyCache(1024)
	s.Cache.now = clk.Now
	return s, mrs
}

// With the cache on, a key hammered over simulated time must be allowed
// exactly as often as without it, while most denials skip Redis.
func TestDenyCacheKeepsExactRate(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	s, mrs := newShardedWithCache(t, 3, clk)
	ctx := context.Background()
	p := Policy{Capacity: 20, RefillPerSec: 37}

	allowed, cached := 0, 0
	const steps = 3_000
	for i := 0; i < steps; i++ {
		res, err := s.Allow(ctx, "hot", p, 1)
		if err != nil {
			t.Fatal(err)
		}
		if res.Allowed {
			allowed++
		}
		if res.Cached {
			cached++
		}
		clk.mu.Lock()
		clk.t = clk.t.Add(time.Millisecond)
		clk.mu.Unlock()
		for _, mr := range mrs {
			mr.SetTime(clk.Now())
		}
	}
	if want := 20 + 110; allowed != want {
		t.Fatalf("allowed %d, want %d (cache changed the rate)", allowed, want)
	}
	if denied := steps - allowed; cached < denied*9/10 {
		t.Fatalf("only %d of %d denials served from cache", cached, denied)
	}
}

func TestDenyCacheConcurrentExactCapacity(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	s, _ := newShardedWithCache(t, 3, clk)
	p := Policy{Capacity: 10, RefillPerSec: 0.0001}

	var allowed int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := s.Allow(context.Background(), "hot", p, 1)
			if err == nil && res.Allowed {
				atomic.AddInt64(&allowed, 1)
			}
		}()
	}
	wg.Wait()
	if allowed != 10 {
		t.Fatalf("expected exactly 10 allowed, got %d", allowed)
	}
}
