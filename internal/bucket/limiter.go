package bucket

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limiter struct {
	rdb    redis.UniversalClient
	script *redis.Script
	now    func() time.Time
}

func New(rdb redis.UniversalClient) *Limiter {
	return &Limiter{
		rdb:    rdb,
		script: redis.NewScript(tokenBucketLua),
		now:    time.Now,
	}
}

// WithClock overrides the clock source (useful in tests).
func (l *Limiter) WithClock(now func() time.Time) *Limiter {
	l.now = now
	return l
}

func (l *Limiter) Allow(ctx context.Context, key string, p Policy, n int64) (Result, error) {
	if err := ValidateKey(key); err != nil {
		return Result{}, err
	}
	if err := p.Validate(); err != nil {
		return Result{}, err
	}
	if n <= 0 {
		return Result{}, fmt.Errorf("%w: cost must be > 0", ErrInvalidRequest)
	}
	if n > p.Capacity {
		return Result{Allowed: false, Remaining: p.Capacity, RetryAfterMs: -1}, nil
	}

	nowMs := l.now().UnixMilli()

	raw, err := l.script.Run(ctx, l.rdb, []string{key},
		p.Capacity, p.RefillPerSec, n, p.TTL.Milliseconds(), nowMs,
	).Slice()
	if err != nil {
		return Result{}, err
	}
	if len(raw) != 3 {
		return Result{}, fmt.Errorf("unexpected lua reply len=%d: %v", len(raw), raw)
	}

	allowed, _ := raw[0].(int64)
	remaining, _ := raw[1].(int64)
	retry, _ := raw[2].(int64)

	return Result{
		Allowed:      allowed == 1,
		Remaining:    remaining,
		RetryAfterMs: retry,
	}, nil
}

func (l *Limiter) Close() error {
	if l.rdb == nil {
		return nil
	}
	return l.rdb.Close()
}
