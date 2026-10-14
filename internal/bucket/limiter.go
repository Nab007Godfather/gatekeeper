package bucket

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Limiter evaluates token-bucket policies against a Redis node.
type Limiter struct {
	rdb    redis.UniversalClient
	script *redis.Script
}

// New builds a Limiter bound to a Redis client.
func New(rdb redis.UniversalClient) *Limiter {
	return &Limiter{
		rdb:    rdb,
		script: redis.NewScript(tokenBucketLua),
	}
}

// Allow checks + consumes n tokens for key under policy p.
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
		// Never allowed; short-circuit to avoid a wasted round trip.
		return Result{Allowed: false, Remaining: p.Capacity, RetryAfterMs: -1}, nil
	}

	raw, err := l.script.Run(ctx, l.rdb, []string{key},
		p.Capacity, p.RefillPerSec, n, p.TTL.Milliseconds(),
	).Slice()
	if err != nil {
		return Result{}, err
	}
	if len(raw) != 3 {
		return Result{}, errors.New("unexpected lua reply")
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

// Close releases the underlying Redis client.
//
// redis.UniversalClient already includes Close() in its interface, so this
// is always safe for the concrete types returned by redis.NewClient and
// redis.NewClusterClient.
func (l *Limiter) Close() error {
	if l.rdb == nil {
		return nil
	}
	return l.rdb.Close()
}