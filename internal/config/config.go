// Package config loads gatekeeper settings from the environment.
package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// FailurePolicy decides what happens to a request when Redis is unavailable.
type FailurePolicy string

// Supported failure policies.
const (
	FailOpen   FailurePolicy = "open"
	FailClosed FailurePolicy = "closed"
)

// Config holds all runtime settings.
type Config struct {
	HTTPAddr      string
	PprofAddr     string // empty disables the pprof server
	RedisAddrs    []string
	FailurePolicy FailurePolicy
	DefaultCap    int64
	DefaultRefill float64
	DefaultTTL    time.Duration
	// RedisTimeout bounds each limiter call; on expiry the failure policy applies.
	RedisTimeout time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// FromEnv reads configuration from the environment. A variable that is set
// but cannot be parsed is an error rather than a silent fallback to the default.
func FromEnv() (Config, error) {
	var errs []error
	c := Config{
		HTTPAddr:      getenv("HTTP_ADDR", ":8080"),
		PprofAddr:     pprofAddr(),
		RedisAddrs:    splitComma(getenv("REDIS_ADDRS", "localhost:6379")),
		FailurePolicy: FailurePolicy(strings.ToLower(getenv("FAILURE_POLICY", "open"))),
		DefaultCap:    getenvInt("DEFAULT_CAPACITY", 100, &errs),
		DefaultRefill: getenvFloat("DEFAULT_REFILL_PER_SEC", 0.0001, &errs),
		DefaultTTL:    getenvDuration("DEFAULT_TTL", time.Minute, &errs),
		RedisTimeout:  getenvDuration("REDIS_TIMEOUT", 100*time.Millisecond, &errs),
		ReadTimeout:   5 * time.Second,
		WriteTimeout:  10 * time.Second,
	}
	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	switch c.FailurePolicy {
	case FailOpen, FailClosed:
	default:
		return Config{}, fmt.Errorf("invalid FAILURE_POLICY %q", c.FailurePolicy)
	}
	if len(c.RedisAddrs) == 0 {
		return Config{}, fmt.Errorf("no REDIS_ADDRS configured")
	}
	// A bad default policy would make every request fail inside the limiter,
	// which fail-open would then silently turn into "allow everything".
	if c.DefaultCap <= 0 {
		return Config{}, fmt.Errorf("DEFAULT_CAPACITY must be > 0, got %d", c.DefaultCap)
	}
	if c.DefaultRefill <= 0 || math.IsNaN(c.DefaultRefill) || math.IsInf(c.DefaultRefill, 0) {
		return Config{}, fmt.Errorf("DEFAULT_REFILL_PER_SEC must be > 0, got %v", c.DefaultRefill)
	}
	if c.DefaultTTL.Milliseconds() <= 0 {
		return Config{}, fmt.Errorf("DEFAULT_TTL must be >= 1ms, got %s", c.DefaultTTL)
	}
	if c.RedisTimeout < 0 {
		return Config{}, fmt.Errorf("REDIS_TIMEOUT must be >= 0, got %s", c.RedisTimeout)
	}
	return c, nil
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// pprofAddr defaults to localhost:6060; PPROF_ADDR set to "" disables pprof.
func pprofAddr() string {
	if v, ok := os.LookupEnv("PPROF_ADDR"); ok {
		return v
	}
	return "localhost:6060"
}

func getenvInt(k string, d int64, errs *[]error) int64 {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", k, err))
		return d
	}
	return n
}

func getenvFloat(k string, d float64, errs *[]error) float64 {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", k, err))
		return d
	}
	return f
}

func getenvDuration(k string, d time.Duration, errs *[]error) time.Duration {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	dur, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", k, err))
		return d
	}
	return dur
}

func splitComma(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
