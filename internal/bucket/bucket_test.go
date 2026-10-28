package bucket

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// clock allows tests to advance time deterministically.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Unix(1_700_000_000, 0)} }
func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestLimiter(t *testing.T) (*Limiter, *clock) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close(); mr.Close() })

	clk := newClock()
	return New(rdb).WithClock(clk.Now), clk
}

func TestAllowUntilCapacity(t *testing.T) {
	l, _ := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 5, RefillPerSec: 1, TTL: time.Minute}

	for i := 0; i < 5; i++ {
		res, err := l.Allow(ctx, "k", p, 1)
		if err != nil || !res.Allowed {
			t.Fatalf("request %d: allowed=%v err=%v", i, res.Allowed, err)
		}
	}
	res, err := l.Allow(ctx, "k", p, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed {
		t.Fatalf("expected deny after capacity")
	}
	if res.RetryAfterMs <= 0 {
		t.Fatalf("expected positive retry_after_ms, got %d", res.RetryAfterMs)
	}
}

func TestRefillOverTime(t *testing.T) {
	l, clk := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 1, RefillPerSec: 10, TTL: time.Minute}

	if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
		t.Fatal("first should be allowed")
	}
	if res, _ := l.Allow(ctx, "k", p, 1); res.Allowed {
		t.Fatal("second should be denied")
	}

	clk.Advance(200 * time.Millisecond)

	if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
		t.Fatal("after refill should be allowed")
	}
}

func TestIndependentKeys(t *testing.T) {
	l, _ := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 1, RefillPerSec: 1, TTL: time.Minute}

	if res, _ := l.Allow(ctx, "a", p, 1); !res.Allowed {
		t.Fatal("a first")
	}
	if res, _ := l.Allow(ctx, "a", p, 1); res.Allowed {
		t.Fatal("a second should be denied")
	}
	if res, _ := l.Allow(ctx, "b", p, 1); !res.Allowed {
		t.Fatal("b should be unaffected")
	}
}

func TestInvalidPolicy(t *testing.T) {
	l, _ := newTestLimiter(t)
	ctx := context.Background()

	cases := []Policy{
		{Capacity: 0, RefillPerSec: 1, TTL: time.Minute},
		{Capacity: 1, RefillPerSec: 0, TTL: time.Minute},
		{Capacity: 1, RefillPerSec: 1, TTL: 0},
	}
	for i, p := range cases {
		if _, err := l.Allow(ctx, "k", p, 1); err == nil {
			t.Fatalf("case %d expected error", i)
		}
	}
	if _, err := l.Allow(ctx, "", Policy{Capacity: 1, RefillPerSec: 1, TTL: time.Minute}, 1); err == nil {
		t.Fatal("empty key should error")
	}
}

func TestConcurrentCapacity(t *testing.T) {
	l, _ := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 10, RefillPerSec: 0.0001, TTL: time.Minute}

	var allowed int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := l.Allow(ctx, "hot", p, 1)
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
