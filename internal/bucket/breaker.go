package bucket

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Nab007Godfather/gatekeeper/internal/metrics"
)

// ErrShardUnavailable is returned, without contacting Redis, while a shard's
// circuit breaker is open. The caller applies its failure policy as for any
// other Redis error.
var ErrShardUnavailable = errors.New("shard unavailable: circuit open")

// BreakerState is the state of a circuit breaker, as exported in the
// gatekeeper_breaker_state metric.
type BreakerState int

// Breaker states.
const (
	BreakerClosed   BreakerState = 0 // calls go to Redis
	BreakerOpen     BreakerState = 1 // calls fail fast until the cooldown ends
	BreakerHalfOpen BreakerState = 2 // one probe call decides whether to close
)

// Breaker is a per-shard circuit breaker. After Threshold consecutive shard
// failures it opens and fails calls immediately for Cooldown, so a dead or
// stalled shard costs requests nothing instead of the full Redis timeout.
// After the cooldown a single probe call is let through: success closes the
// breaker, failure reopens it for another cooldown.
//
// A nil *Breaker is valid and never trips.
type Breaker struct {
	shard     string
	threshold int
	cooldown  time.Duration
	now       func() time.Time

	mu       sync.Mutex
	state    BreakerState
	failures int
	openedAt time.Time
	probing  bool
}

// NewBreaker returns a breaker for shard, or nil (disabled) when threshold <= 0.
func NewBreaker(shard string, threshold int, cooldown time.Duration) *Breaker {
	if threshold <= 0 {
		return nil
	}
	b := &Breaker{shard: shard, threshold: threshold, cooldown: cooldown, now: time.Now}
	metrics.BreakerState.WithLabelValues(shard).Set(float64(BreakerClosed))
	return b
}

// State returns the current state.
func (b *Breaker) State() BreakerState {
	if b == nil {
		return BreakerClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Allow reports whether a call may go to the shard. Every call that is allowed
// must be followed by exactly one Record.
func (b *Breaker) Allow() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerOpen:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.setState(BreakerHalfOpen)
		b.probing = true
		return true
	case BreakerHalfOpen:
		if b.probing {
			return false // one probe at a time
		}
		b.probing = true
		return true
	default:
		return true
	}
}

// Record reports the outcome of a call admitted by Allow.
func (b *Breaker) Record(err error) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !countsAsShardFailure(err) {
		if err != nil {
			// The caller gave up (e.g. client disconnected): says nothing
			// about the shard. Free the probe slot so another call can probe.
			if b.state == BreakerHalfOpen {
				b.probing = false
			}
			return
		}
		b.failures = 0
		if b.state != BreakerClosed {
			b.probing = false
			b.setState(BreakerClosed)
			slog.Info("circuit breaker closed", "shard", b.shard)
		}
		return
	}
	if b.state == BreakerOpen {
		return // a call started before the breaker opened; keep the cooldown
	}
	b.failures++
	if b.state == BreakerHalfOpen || b.failures >= b.threshold {
		b.failures = 0
		b.probing = false
		b.openedAt = b.now()
		if b.state == BreakerClosed { // half-open -> open is a failed probe, not a new outage
			metrics.BreakerOpenedTotal.WithLabelValues(b.shard).Inc()
			slog.Warn("circuit breaker opened", "shard", b.shard, "cooldown", b.cooldown, "last_err", err)
		}
		b.setState(BreakerOpen)
	}
}

func (b *Breaker) setState(s BreakerState) {
	b.state = s
	metrics.BreakerState.WithLabelValues(b.shard).Set(float64(s))
}

// countsAsShardFailure reports whether err says the shard is unhealthy. Bad
// input and calls cancelled by the caller do not; timeouts and Redis or
// network errors do.
func countsAsShardFailure(err error) bool {
	if err == nil || errors.Is(err, ErrInvalidRequest) || errors.Is(err, context.Canceled) {
		return false
	}
	return true
}
