package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type FailurePolicy string

const (
	FailOpen   FailurePolicy = "open"
	FailClosed FailurePolicy = "closed"
)

type Config struct {
	HTTPAddr      string
	RedisAddrs    []string
	FailurePolicy FailurePolicy
	DefaultCap    int64
	DefaultRefill float64
	DefaultTTL    time.Duration
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
}

func FromEnv() (Config, error) {
	c := Config{
		HTTPAddr:      getenv("HTTP_ADDR", ":8080"),
		RedisAddrs:    splitComma(getenv("REDIS_ADDRS", "localhost:6379")),
		FailurePolicy: FailurePolicy(strings.ToLower(getenv("FAILURE_POLICY", "open"))),
		DefaultCap:    getenvInt("DEFAULT_CAPACITY", 100),
		DefaultRefill: getenvFloat("DEFAULT_REFILL_PER_SEC", 0.0001),
		DefaultTTL:    getenvDuration("DEFAULT_TTL", time.Minute),
		ReadTimeout:   5 * time.Second,
		WriteTimeout:  10 * time.Second,
	}
	switch c.FailurePolicy {
	case FailOpen, FailClosed:
	default:
		return Config{}, fmt.Errorf("invalid FAILURE_POLICY %q", c.FailurePolicy)
	}
	if len(c.RedisAddrs) == 0 {
		return Config{}, fmt.Errorf("no REDIS_ADDRS configured")
	}
	return c, nil
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func getenvInt(k string, d int64) int64 {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return d
}

func getenvFloat(k string, d float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return d
}

func getenvDuration(k string, d time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if dur, err := time.ParseDuration(v); err == nil {
			return dur
		}
	}
	return d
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