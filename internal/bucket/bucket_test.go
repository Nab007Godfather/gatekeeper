package bucket

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestLimiter(t *testing.T) *Limiter {
	t.Helper()
	l, _ := newTestLimiterWithRedis(t)
	return l
}

// newTestLimiterWithRedis also returns the miniredis instance so tests can
// control the clock that the Lua script reads via TIME.
func newTestLimiterWithRedis(t *testing.T) (*Limiter, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	mr.SetTime(time.Unix(1_700_000_000, 0))
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close(); mr.Close() })

	return New(rdb), mr
}

// advance moves both the TIME clock and key TTLs forward.
func advance(mr *miniredis.Miniredis, now *time.Time, d time.Duration) {
	*now = now.Add(d)
	mr.SetTime(*now)
	mr.FastForward(d)
}

func TestAllowUntilCapacity(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 5, RefillPerSec: 1}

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
	l, mr := newTestLimiterWithRedis(t)
	now := time.Unix(1_700_000_000, 0)
	ctx := context.Background()
	p := Policy{Capacity: 1, RefillPerSec: 10}

	if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
		t.Fatal("first should be allowed")
	}
	if res, _ := l.Allow(ctx, "k", p, 1); res.Allowed {
		t.Fatal("second should be denied")
	}

	advance(mr, &now, 50*time.Millisecond) // 0.5 tokens: still short
	if res, _ := l.Allow(ctx, "k", p, 1); res.Allowed {
		t.Fatal("half a token should not be enough")
	}

	advance(mr, &now, 60*time.Millisecond) // 1.1 tokens
	if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
		t.Fatal("after refill should be allowed")
	}
}

// A bucket must not expire before it has refilled: an expired key is read as
// a full bucket, so an early expiry would hand out free tokens.
func TestIdleExpiryDoesNotGrantFreeTokens(t *testing.T) {
	l, mr := newTestLimiterWithRedis(t)
	now := time.Unix(1_700_000_000, 0)
	ctx := context.Background()
	// 1000s to refill fully, but a TTL of only 1 minute.
	p := Policy{Capacity: 10, RefillPerSec: 0.01}

	for i := 0; i < 10; i++ {
		if res, _ := l.Allow(ctx, "idle", p, 1); !res.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}

	advance(mr, &now, 2*time.Minute) // past TTL, only ~1.2 tokens refilled
	if !mr.Exists("idle") {
		t.Fatal("bucket expired before it refilled")
	}
	allowed := 0
	for i := 0; i < 10; i++ {
		if res, _ := l.Allow(ctx, "idle", p, 1); res.Allowed {
			allowed++
		}
	}
	if allowed != 1 {
		t.Fatalf("expected 1 allowed after 2m idle, got %d", allowed)
	}
}

func TestIndependentKeys(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 1, RefillPerSec: 1}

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
	l := newTestLimiter(t)
	ctx := context.Background()

	cases := []Policy{
		{Capacity: 0, RefillPerSec: 1},
		{Capacity: 1, RefillPerSec: 0},
		{Capacity: 1, RefillPerSec: math.NaN()},
		{Capacity: 1, RefillPerSec: math.Inf(1)},
		{Capacity: 1, RefillPerSec: MaxRefillPerSec * 2},
	}
	for i, p := range cases {
		if _, err := l.Allow(ctx, "k", p, 1); err == nil {
			t.Fatalf("case %d expected error", i)
		}
	}
	if _, err := l.Allow(ctx, "k", Policy{Capacity: 1, RefillPerSec: 1}, 2); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("cost above capacity: want ErrInvalidRequest, got %v", err)
	}
	if _, err := l.Allow(ctx, "", Policy{Capacity: 1, RefillPerSec: 1}, 1); err == nil {
		t.Fatal("empty key should error")
	}
}

func TestConcurrentCapacity(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 10, RefillPerSec: 0.0001}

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

func TestPreloadLoadsScript(t *testing.T) {
	l, mr := newTestLimiterWithRedis(t)
	if err := l.Preload(context.Background()); err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	exists, err := rdb.ScriptExists(context.Background(), l.script.Hash()).Result()
	if err != nil || len(exists) != 1 || !exists[0] {
		t.Fatalf("script not loaded: %v %v", exists, err)
	}
}
