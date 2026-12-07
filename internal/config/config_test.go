package config

import (
	"testing"
	"time"
)

func TestFromEnvDefaults(t *testing.T) {
	for _, k := range []string{"HTTP_ADDR", "REDIS_ADDRS", "FAILURE_POLICY", "DEFAULT_CAPACITY",
		"DEFAULT_REFILL_PER_SEC", "DENY_CACHE_SIZE", "REDIS_TIMEOUT", "BREAKER_THRESHOLD", "BREAKER_COOLDOWN"} {
		t.Setenv(k, "")
	}
	c, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if c.DefaultCap != 100 || c.FailurePolicy != FailOpen || c.RedisTimeout != 100*time.Millisecond ||
		c.BreakerThreshold != 5 || c.BreakerCooldown != 2*time.Second {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestFromEnvRejectsBadValues(t *testing.T) {
	cases := map[string]string{
		"DEFAULT_CAPACITY":       "abc",
		"DEFAULT_REFILL_PER_SEC": "0",
		"DENY_CACHE_SIZE":        "-1",
		"FAILURE_POLICY":         "maybe",
		"REDIS_TIMEOUT":          "-1s",
		"BREAKER_THRESHOLD":      "-1",
		"BREAKER_COOLDOWN":       "0s",
	}
	for k, v := range cases {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, v)
			if _, err := FromEnv(); err == nil {
				t.Fatalf("%s=%q: expected error", k, v)
			}
		})
	}
}
