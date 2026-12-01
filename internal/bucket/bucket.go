// Package bucket implements an atomic Redis token bucket (GCRA), its sharded
// wrapper and a local deny cache.
package bucket

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// MaxRefillPerSec bounds the refill rate per key.
const MaxRefillPerSec = 1e6

// MaxRefillWindow bounds capacity/rate (the time to refill an empty bucket):
// the script keeps that span in nanoseconds inside a Lua double, which is
// exact only below 2^53 ns (~104 days).
const MaxRefillWindow = 90 * 24 * time.Hour

// Policy defines the token-bucket parameters for a key. A bucket key expires
// exactly when the bucket would be full again, so no TTL is configured.
type Policy struct {
	Capacity     int64
	RefillPerSec float64
}

// Validate enforces sane, non-zero parameters.
func (p Policy) Validate() error {
	if p.Capacity <= 0 {
		return errors.New("capacity must be > 0")
	}
	if p.RefillPerSec <= 0 || math.IsNaN(p.RefillPerSec) || math.IsInf(p.RefillPerSec, 0) {
		return errors.New("refill rate must be > 0")
	}
	if p.RefillPerSec > MaxRefillPerSec {
		return fmt.Errorf("refill rate must be <= %g per second", float64(MaxRefillPerSec))
	}
	if float64(p.Capacity)/p.RefillPerSec > MaxRefillWindow.Seconds() {
		return fmt.Errorf("capacity/refill rate must be <= %s", MaxRefillWindow)
	}
	return nil
}

// Result is the outcome of a token-bucket check.
type Result struct {
	Allowed   bool
	Remaining int64
	// RetryAfter is the exact time until the request could succeed (0 if allowed).
	RetryAfter time.Duration
	// RetryAfterMs is RetryAfter rounded up to whole milliseconds.
	RetryAfterMs int64
	// Cached is true when a deny was served from the local deny cache.
	Cached bool
}

func newResult(allowed bool, remaining int64, retry time.Duration) Result {
	return Result{
		Allowed:      allowed,
		Remaining:    remaining,
		RetryAfter:   retry,
		RetryAfterMs: int64((retry + time.Millisecond - 1) / time.Millisecond),
	}
}

// ErrInvalidRequest is returned when the caller passes bad input.
var ErrInvalidRequest = errors.New("invalid request")

// ValidateKey rejects empty or oversized keys.
func ValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: empty key", ErrInvalidRequest)
	}
	if len(key) > 256 {
		return fmt.Errorf("%w: key too long", ErrInvalidRequest)
	}
	return nil
}
