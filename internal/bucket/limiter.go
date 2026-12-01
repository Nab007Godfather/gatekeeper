package bucket

import (
	"context"
	"fmt"
	"time"

	"github.com/Nab007Godfather/gatekeeper/internal/metrics"
	"github.com/redis/go-redis/v9"
)

// Limiter evaluates token buckets on a single Redis instance.
type Limiter struct {
	rdb    redis.UniversalClient
	script *redis.Script
}

// New returns a Limiter that runs the GCRA token-bucket script on rdb.
func New(rdb redis.UniversalClient) *Limiter {
	return &Limiter{
		rdb:    rdb,
		script: redis.NewScript(tokenBucketLua),
	}
}

// Allow atomically refills the bucket for key and tries to take n tokens.
func (l *Limiter) Allow(ctx context.Context, key string, p Policy, n int64) (Result, error) {
	if err := validateRequest(key, p, n); err != nil {
		return Result{}, err
	}

	start := time.Now()
	raw, err := l.script.Run(ctx, l.rdb, []string{key},
		p.Capacity, p.RefillPerSec, n,
	).Slice()
	metrics.ScriptLatency.Observe(time.Since(start).Seconds())
	if err != nil {
		return Result{}, err
	}
	if len(raw) != 3 {
		return Result{}, fmt.Errorf("unexpected lua reply len=%d: %v", len(raw), raw)
	}

	allowed, ok := raw[0].(int64)
	if !ok {
		return Result{}, fmt.Errorf("unexpected lua allowed value type %T", raw[0])
	}
	remaining, ok := raw[1].(int64)
	if !ok {
		return Result{}, fmt.Errorf("unexpected lua remaining value type %T", raw[1])
	}
	retryNs, ok := raw[2].(int64)
	if !ok {
		return Result{}, fmt.Errorf("unexpected lua retry_after value type %T", raw[2])
	}

	return newResult(allowed == 1, remaining, time.Duration(retryNs)), nil
}

func validateRequest(key string, p Policy, n int64) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	if n <= 0 {
		return fmt.Errorf("%w: cost must be > 0", ErrInvalidRequest)
	}
	if n > p.Capacity {
		return fmt.Errorf("%w: cost exceeds capacity", ErrInvalidRequest)
	}
	return nil
}

// Preload loads the Lua script into Redis so the first requests hit EVALSHA
// directly instead of each paying a NOSCRIPT miss plus a full EVAL.
func (l *Limiter) Preload(ctx context.Context) error {
	return l.script.Load(ctx, l.rdb).Err()
}

// Close closes the underlying Redis client.
func (l *Limiter) Close() error {
	if l.rdb == nil {
		return nil
	}
	return l.rdb.Close()
}
