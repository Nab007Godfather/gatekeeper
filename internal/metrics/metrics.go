// Package metrics defines the Prometheus metrics gatekeeper exports.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// latencyBuckets resolves sub-millisecond latencies (100us .. ~1.6s);
// prometheus.DefBuckets starts at 5ms and cannot show a sub-ms p99.
var latencyBuckets = prometheus.ExponentialBuckets(0.0001, 2, 15)

// Exported metrics, registered on the default Prometheus registry.
var (
	RequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gatekeeper_requests_total",
		Help: "Total allow requests by decision.",
	}, []string{"decision"}) // allowed | denied | error

	RedisErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gatekeeper_redis_errors_total",
		Help: "Redis errors while evaluating a bucket.",
	})

	FailOpenTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gatekeeper_failopen_total",
		Help: "Requests allowed because Redis was unavailable and policy is fail-open.",
	})

	ScriptLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "gatekeeper_script_seconds",
		Help:    "Lua script round-trip latency.",
		Buckets: latencyBuckets,
	})

	RequestLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "gatekeeper_request_seconds",
		Help:    "HTTP allow request latency.",
		Buckets: latencyBuckets,
	})

	RedisErrorsByShard = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gatekeeper_redis_errors_by_shard_total",
		Help: "Redis errors by shard address.",
	}, []string{"shard"})

	DenyCacheHits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "gatekeeper_deny_cache_hits_total",
		Help: "Requests denied from the local deny cache without a Redis call.",
	})

	BreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gatekeeper_breaker_state",
		Help: "Circuit breaker state per shard: 0 closed, 1 open, 2 half-open.",
	}, []string{"shard"})

	BreakerOpenedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gatekeeper_breaker_opened_total",
		Help: "Times a shard's circuit breaker opened.",
	}, []string{"shard"})

	BreakerRejectedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gatekeeper_breaker_rejected_total",
		Help: "Calls failed fast because the shard's circuit breaker was open.",
	}, []string{"shard"})

	ShardRoutedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gatekeeper_shard_routed_total",
		Help: "Keys routed per shard address.",
	}, []string{"shard"})
)
