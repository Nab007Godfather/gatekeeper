// Package bucket implements an atomic Redis token bucket and its sharded wrapper.
package bucket

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Policy defines the token-bucket parameters for a key.
type Policy struct {
	Capacity     int64
	RefillPerSec float64
	TTL          time.Duration
}

// Validate enforces sane, non-zero parameters.
func (p Policy) Validate() error {
	if p.Capacity <= 0 {
		return errors.New("capacity must be > 0")
	}
	if p.RefillPerSec <= 0 || math.IsNaN(p.RefillPerSec) || math.IsInf(p.RefillPerSec, 0) {
		return errors.New("refill rate must be > 0")
	}
	if p.TTL.Milliseconds() <= 0 {
		return errors.New("ttl must be > 0")
	}
	return nil
}

// Result is the outcome of a token-bucket check.
type Result struct {
	Allowed      bool
	Remaining    int64
	RetryAfterMs int64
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
