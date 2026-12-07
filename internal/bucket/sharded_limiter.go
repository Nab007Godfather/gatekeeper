package bucket

import (
	"context"
	"errors"
	"fmt"

	"github.com/Nab007Godfather/gatekeeper/internal/metrics"
	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

// ShardedLimiter routes each key to one Limiter via a consistent hash ring.
type ShardedLimiter struct {
	Ring     *ring.Ring
	Limiters map[string]*Limiter
	// Cache, when non-nil, answers repeat requests for throttled keys locally.
	Cache *DenyCache
	// Breakers holds an optional circuit breaker per shard (keyed like Limiters).
	Breakers map[string]*Breaker
}

// NewSharded builds a ShardedLimiter; limiters is keyed by ring node name.
func NewSharded(r *ring.Ring, limiters map[string]*Limiter) *ShardedLimiter {
	return &ShardedLimiter{Ring: r, Limiters: limiters}
}

// Allow evaluates key on the shard that owns it.
func (s *ShardedLimiter) Allow(ctx context.Context, key string, p Policy, n int64) (Result, error) {
	// Reject bad input before routing so it is not counted as a shard error.
	if err := validateRequest(key, p, n); err != nil {
		return Result{}, err
	}
	if res, ok := s.Cache.Check(key, p, n); ok {
		metrics.DenyCacheHits.Inc()
		return res, nil
	}
	shard := s.Ring.Get(key)
	if shard == "" {
		return Result{}, fmt.Errorf("empty ring")
	}
	metrics.ShardRoutedTotal.WithLabelValues(shard).Inc()

	l, ok := s.Limiters[shard]
	if !ok {
		return Result{}, fmt.Errorf("no limiter for shard %s", shard)
	}
	b := s.Breakers[shard]
	if !b.Allow() {
		metrics.BreakerRejectedTotal.WithLabelValues(shard).Inc()
		return Result{}, fmt.Errorf("%w: %s", ErrShardUnavailable, shard)
	}
	sentAt := s.Cache.Now() // same clock the cache later compares against
	res, err := l.Allow(ctx, key, p, n)
	b.Record(err)
	if err != nil {
		if !errors.Is(err, ErrInvalidRequest) {
			metrics.RedisErrorsByShard.WithLabelValues(shard).Inc()
		}
		return res, err
	}
	s.Cache.Store(key, p, n, sentAt, res)
	return res, nil
}

// Close releases all underlying Redis clients.
func (s *ShardedLimiter) Close() error {
	var firstErr error
	for _, l := range s.Limiters {
		if err := l.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
