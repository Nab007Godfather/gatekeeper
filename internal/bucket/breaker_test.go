package bucket

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

var errShard = errors.New("dial tcp: connection refused")

func newTestBreaker(threshold int, cooldown time.Duration) (*Breaker, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	b := NewBreaker("test", threshold, cooldown)
	b.now = clk.Now
	return b, clk
}

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)
	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatalf("call %d rejected before threshold", i)
		}
		b.Record(errShard)
	}
	if b.State() != BreakerClosed {
		t.Fatalf("state after 2 failures = %v, want closed", b.State())
	}
	b.Allow()
	b.Record(errShard)
	if b.State() != BreakerOpen {
		t.Fatalf("state after 3 failures = %v, want open", b.State())
	}
	if b.Allow() {
		t.Fatal("open breaker allowed a call")
	}
}

func TestBreakerSuccessResetsFailureCount(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)
	for i := 0; i < 10; i++ {
		b.Allow()
		b.Record(errShard)
		b.Allow()
		b.Record(errShard)
		b.Allow()
		b.Record(nil) // never 3 in a row
	}
	if b.State() != BreakerClosed {
		t.Fatalf("interleaved failures opened the breaker: %v", b.State())
	}
}

func TestBreakerHalfOpenProbe(t *testing.T) {
	b, clk := newTestBreaker(1, time.Second)
	b.Allow()
	b.Record(errShard)

	clk.Advance(999 * time.Millisecond)
	if b.Allow() {
		t.Fatal("allowed a call before the cooldown ended")
	}
	clk.Advance(time.Millisecond)
	if !b.Allow() {
		t.Fatal("no probe after the cooldown")
	}
	if b.State() != BreakerHalfOpen {
		t.Fatalf("state = %v, want half-open", b.State())
	}
	if b.Allow() {
		t.Fatal("second concurrent probe allowed")
	}

	// Failed probe: open again for a full cooldown.
	b.Record(errShard)
	if b.State() != BreakerOpen || b.Allow() {
		t.Fatal("failed probe did not reopen the breaker")
	}
	clk.Advance(time.Second)
	if !b.Allow() {
		t.Fatal("no probe after the second cooldown")
	}
	b.Record(nil)
	if b.State() != BreakerClosed || !b.Allow() {
		t.Fatal("successful probe did not close the breaker")
	}
}

func TestBreakerIgnoresCallerErrors(t *testing.T) {
	b, clk := newTestBreaker(1, time.Second)
	for _, err := range []error{
		fmt.Errorf("%w: empty key", ErrInvalidRequest),
		context.Canceled,
	} {
		b.Allow()
		b.Record(err)
		if b.State() != BreakerClosed {
			t.Fatalf("%v opened the breaker", err)
		}
	}

	// A cancelled probe frees the probe slot instead of deciding anything.
	b.Allow()
	b.Record(context.DeadlineExceeded) // timeouts do count
	clk.Advance(time.Second)
	b.Allow()
	b.Record(context.Canceled)
	if b.State() != BreakerHalfOpen || !b.Allow() {
		t.Fatal("cancelled probe did not free the probe slot")
	}
}

func TestBreakerLateFailureKeepsCooldown(t *testing.T) {
	b, clk := newTestBreaker(1, time.Second)
	b.Allow()
	b.Allow() // second call in flight before the breaker opens
	b.Record(errShard)
	clk.Advance(900 * time.Millisecond)
	b.Record(errShard) // the straggler fails late
	clk.Advance(100 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("straggler failure extended the cooldown")
	}
}

func TestNilBreakerNeverTrips(t *testing.T) {
	b := NewBreaker("x", 0, time.Second)
	if b != nil {
		t.Fatal("threshold 0 should disable the breaker")
	}
	for i := 0; i < 100; i++ {
		if !b.Allow() {
			t.Fatal("nil breaker rejected a call")
		}
		b.Record(errShard)
	}
}

func TestBreakerConcurrentSingleProbe(t *testing.T) {
	b, clk := newTestBreaker(1, time.Second)
	b.Allow()
	b.Record(errShard)
	clk.Advance(time.Second)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 1 {
		t.Fatalf("%d probes allowed, want 1", allowed.Load())
	}
}

// TestShardedBreakerFailsFastAndRecovers stops one real (miniredis) shard and
// checks that its keys fail fast with ErrShardUnavailable, the other shard
// keeps working, and the breaker closes once the shard is back.
func TestShardedBreakerFailsFastAndRecovers(t *testing.T) {
	r := ring.New(100)
	limiters := map[string]*Limiter{}
	breakers := map[string]*Breaker{}
	servers := map[string]*miniredis.Miniredis{}
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	for i := 0; i < 2; i++ {
		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
		t.Cleanup(func() { _ = rdb.Close() })
		limiters[mr.Addr()] = New(rdb)
		b := NewBreaker(mr.Addr(), 3, time.Second)
		b.now = clk.Now
		breakers[mr.Addr()] = b
		servers[mr.Addr()] = mr
		r.Add(mr.Addr())
	}
	s := NewSharded(r, limiters)
	s.Breakers = breakers
	p := Policy{Capacity: 1000, RefillPerSec: 1}
	ctx := context.Background()

	// One key per shard.
	keyOn := map[string]string{}
	for i := 0; len(keyOn) < 2; i++ {
		k := fmt.Sprintf("k%d", i)
		if _, ok := keyOn[r.Get(k)]; !ok {
			keyOn[r.Get(k)] = k
		}
	}
	var down, up string
	for addr := range servers {
		if down == "" {
			down = addr
		} else {
			up = addr
		}
	}
	servers[down].Close()

	for i := 0; i < 3; i++ {
		if _, err := s.Allow(ctx, keyOn[down], p, 1); err == nil || errors.Is(err, ErrShardUnavailable) {
			t.Fatalf("call %d: want a Redis error before the breaker opens, got %v", i, err)
		}
	}
	if _, err := s.Allow(ctx, keyOn[down], p, 1); !errors.Is(err, ErrShardUnavailable) {
		t.Fatalf("want ErrShardUnavailable once open, got %v", err)
	}
	if _, err := s.Allow(ctx, keyOn[up], p, 1); err != nil {
		t.Fatalf("healthy shard affected: %v", err)
	}

	if err := servers[down].Restart(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if _, err := s.Allow(ctx, keyOn[down], p, 1); err != nil {
		t.Fatalf("probe after restart failed: %v", err)
	}
	if breakers[down].State() != BreakerClosed {
		t.Fatalf("breaker state after successful probe = %v", breakers[down].State())
	}
}
