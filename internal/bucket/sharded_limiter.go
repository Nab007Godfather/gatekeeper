package bucket

import (
	"context"
	"fmt"

	"github.com/Nab007Godfather/gatekeeper/internal/metrics"
	"github.com/Nab007Godfather/gatekeeper/internal/ring"
)

type ShardedLimiter struct {
	Ring     *ring.Ring
	Limiters map[string]*Limiter
}

func NewSharded(r *ring.Ring, limiters map[string]*Limiter) *ShardedLimiter {
	return &ShardedLimiter{Ring: r, Limiters: limiters}
}

func (s *ShardedLimiter) Allow(ctx context.Context, key string, p Policy, n int64) (Result, error) {
	shard := s.Ring.Get(key)
	if shard == "" {
		return Result{}, fmt.Errorf("empty ring")
	}
	metrics.ShardRoutedTotal.WithLabelValues(shard).Inc()

	l, ok := s.Limiters[shard]
	if !ok {
		return Result{}, fmt.Errorf("no limiter for shard %s", shard)
	}
	res, err := l.Allow(ctx, key, p, n)
	if err != nil {
		metrics.RedisErrorsByShard.WithLabelValues(shard).Inc()
	}
	return res, err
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