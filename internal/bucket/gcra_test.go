package bucket

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"
)

// The key must expire exactly when the bucket is full again, no earlier
// (free tokens) and no later (wasted memory).
func TestKeyExpiresWhenBucketFull(t *testing.T) {
	l, mr := newTestLimiterWithRedis(t)
	ctx := context.Background()
	p := Policy{Capacity: 10, RefillPerSec: 2} // 0.5s per token

	for i := 0; i < 3; i++ {
		if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
			t.Fatalf("request %d denied", i)
		}
	}
	// 3 tokens used -> full again in 1.5s.
	if ttl := mr.TTL("k"); ttl != 1500*time.Millisecond {
		t.Fatalf("ttl = %s, want 1.5s", ttl)
	}
	if v, _ := mr.Get("k"); v == "" {
		t.Fatal("missing state")
	} else if n, err := strconv.ParseInt(v, 10, 64); err != nil {
		t.Fatalf("state %q is not an integer: %v", v, err)
	} else if want := time.Unix(1_700_000_000, 0).Add(1500 * time.Millisecond).UnixNano(); n != want {
		t.Fatalf("TAT = %d, want %d", n, want)
	}
}

func TestDenyDoesNotWrite(t *testing.T) {
	l, mr := newTestLimiterWithRedis(t)
	ctx := context.Background()
	p := Policy{Capacity: 1, RefillPerSec: 1}

	if res, _ := l.Allow(ctx, "k", p, 1); !res.Allowed {
		t.Fatal("first should be allowed")
	}
	before, _ := mr.Get("k")
	ttlBefore := mr.TTL("k")
	res, err := l.Allow(ctx, "k", p, 1)
	if err != nil || res.Allowed {
		t.Fatalf("second should be denied: %+v %v", res, err)
	}
	if after, _ := mr.Get("k"); after != before || mr.TTL("k") != ttlBefore {
		t.Fatalf("deny modified state: %q -> %q", before, after)
	}
	if res.RetryAfter != time.Second || res.RetryAfterMs != 1000 {
		t.Fatalf("retry = %s / %dms, want 1s", res.RetryAfter, res.RetryAfterMs)
	}
}

// Simulate a key hammered every millisecond for 3s; the number of allowed
// requests must equal capacity + rate*elapsed exactly.
func TestLongRunRateAccuracy(t *testing.T) {
	l, mr := newTestLimiterWithRedis(t)
	now := time.Unix(1_700_000_000, 0)
	ctx := context.Background()
	p := Policy{Capacity: 20, RefillPerSec: 37} // non-integer microsecond interval

	allowed := 0
	const steps = 3_000
	for i := 0; i < steps; i++ {
		res, err := l.Allow(ctx, "k", p, 1)
		if err != nil {
			t.Fatal(err)
		}
		if res.Allowed {
			allowed++
		}
		advance(mr, &now, time.Millisecond)
	}
	// Elapsed between first and last attempt: (steps-1) ms.
	want := 20 + 110 // floor(37 tokens/s * 2.999s)
	if allowed != want {
		t.Fatalf("allowed %d, want %d", allowed, want)
	}
}

func TestCostAboveOneConsumesTokens(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	p := Policy{Capacity: 10, RefillPerSec: 0.0001}
	if res, _ := l.Allow(ctx, "k", p, 7); !res.Allowed || res.Remaining != 3 {
		t.Fatalf("cost 7: %+v", res)
	}
	if res, _ := l.Allow(ctx, "k", p, 4); res.Allowed || res.Remaining != 3 {
		t.Fatalf("cost 4 should be denied with 3 remaining: %+v", res)
	}
	if res, _ := l.Allow(ctx, "k", p, 3); !res.Allowed || res.Remaining != 0 {
		t.Fatalf("cost 3: %+v", res)
	}
}

// High per-key rates with a non-integer interval exercise the precision
// handling: the count must match the ideal token bucket exactly and never
// exceed it.
func TestHighRateNoDrift(t *testing.T) {
	for _, rate := range []float64{3333, 7919.5} {
		l, mr := newTestLimiterWithRedis(t)
		now := time.Unix(1_700_000_000, 0)
		p := Policy{Capacity: 20, RefillPerSec: rate}
		allowed := 0
		const attempts = 5000 // one every 100us for 0.4999s
		for i := 0; i < attempts; i++ {
			if res, _ := l.Allow(context.Background(), "k", p, 1); res.Allowed {
				allowed++
			}
			advance(mr, &now, 100*time.Microsecond)
		}
		ideal := 20 + int(math.Floor(rate*0.4999))
		if allowed != ideal {
			t.Fatalf("rate %v: allowed %d, ideal %d", rate, allowed, ideal)
		}
	}
}
