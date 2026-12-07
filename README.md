# GATEKEEPER — Distributed Rate Limiter

Token-bucket rate limiter sharded across N Redis nodes via consistent hashing,
exposing a small HTTP API with Prometheus metrics.

## Architecture

```mermaid
graph TB
    Client[Client] --> GK1[Gatekeeper Node 1]
    Client --> GK2[Gatekeeper Node 2]
    Client --> GK3[Gatekeeper Node 3]

    GK1 --> Ring[Consistent Hash Ring]
    GK2 --> Ring
    GK3 --> Ring

    Ring --> R1[Redis Shard 1]
    Ring --> R2[Redis Shard 2]
    Ring --> R3[Redis Shard 3]

    GK1 -.->|/metrics| Prom[Prometheus]
    GK2 -.->|/metrics| Prom
    GK3 -.->|/metrics| Prom
```

## Design decisions

| Decision | Choice | Why |
|---|---|---|
| Algorithm | **Token bucket** over sliding-window-log | O(1) memory, allows controlled bursts; SW-log is precise but O(N) |
| Atomicity | **Lua script** (single `EVALSHA`) | Avoids `WATCH/MULTI` retries; refill + consume must be atomic across app nodes |
| Clock | **Redis `TIME`** inside the script | Removes cross-node clock skew from the correctness argument |
| Sharding | **Consistent hash ring**, 200 vnodes/node | Adding a node moves ~1/N keys; ring is deterministic across app instances |
| Failure mode | **fail-open** (default), configurable to fail-closed | Over-serving is usually better than blocking all traffic; metric `gatekeeper_failopen_total` tracks it |
| Key TTL | `PEXPIRE` = max(`DEFAULT_TTL`, time-to-full) | Idle buckets are garbage-collected, but never before they would have refilled (an expired key reads as a full bucket) |

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/v1/allow` | Check + consume tokens; 200 or 429 with `Retry-After` |
| GET  | `/healthz` | Liveness / readiness |
| GET  | `/metrics` | Prometheus metrics |
| GET  | `:6060/debug/pprof/*` | pprof (localhost only) |

### Example

```bash
curl -s localhost:8081/v1/allow -d '{"key":"user:42","cost":1}'
# {"allowed":true,"remaining":99,"retry_after_ms":0}
```

## Results

Measured with `scripts/bench-native.sh` (results/2026-12-01T13-18-10-native):
3 Redis 7.4 shards + 3 gatekeeper nodes + load generator on **one** 6-core /
12-thread laptop (Ryzen 5 5500U) under WSL2, no Docker. 2,000 virtual clients
(one key each in unique mode, one shared key in hot mode), 5,000 req/s total
open-loop, 3 x 30 s per mode after a 10 s warm-up, fail-closed policy.
Values are the median of the three runs.

| Scenario | Throughput | Errors | Server p50 | Server p99 | Client p50 | Client p99 |
|---|---|---|---|---|---|---|
| Unique-key (2,000 keys) | 5,000 req/s | 0 / 450,000 | 0.57 ms | 3.6 ms | 1.3 ms | 10.2 ms |
| Hot-key (1 key) | 5,000 req/s | 16 / 450,000 | 0.61 ms | 2.8 ms | 1.3 ms | 5.3 ms |

**Docker Compose** (results/2026-12-01T14-09-08-393, same load, Docker
Desktop on the same laptop, no CPU limits): 5,000 req/s, 0 errors in 900,000
requests; server p50 0.80 ms / p99 16.7 ms (unique), 1.20 / 24.8 ms (hot);
client p99 43 / 55 ms. The extra tail comes from Docker Desktop's VM and
networking and from uncapped GOMAXPROCS in each container.

*Server* = time inside gatekeeper (`gatekeeper_request_seconds`, diffed
before/after each run). *Client* = scheduled send to response, so it also
includes the HTTP hop and load-generator scheduling. Errors are fail-closed
503s from requests that exceeded the 100 ms Redis deadline during host stalls.

**Why p99 is not sub-millisecond here:** on this host a bare Redis `PING`
has p50 0.35 ms / p99 1.04 ms / max 5.7 ms (`redis-benchmark -t ping -c 50`),
and every gatekeeper decision needs an HTTP hop plus a Redis round trip. The
Lua script itself sits at the Redis floor (~0.45 ms median), so the tail is
WSL2/Hyper-V scheduling, not limiter code. Run-to-run p99 varies 2-3x for the
same reason. Expect lower numbers on bare-metal Linux; measure before quoting.

Historical runs from before 2026-12-01 were taken through Docker Desktop with
an older harness and are kept only for traceability.

### Correctness

`scripts/verify-correctness.sh` — one key, capacity 100, near-zero refill,
2000 requests (100 in parallel) spread round-robin across the 3 nodes → exits
non-zero unless exactly 100 are allowed. Passed in the run above (100 allowed,
1,900 limited, 0 errors). In the same run, the 2,000 unique-key clients were
allowed 199,994 requests in total across warm-up and all runs: their combined
capacity of 2,000 x 100 plus a few refilled tokens, with no over-admission.

## Run locally

```bash
docker compose -f scripts/docker-compose.yml up -d --build
curl localhost:8081/healthz
```

Prometheus: <http://localhost:9090>

## Build & test

```bash
go build ./...
go test -race ./...
go test -race -tags=integration ./...   # needs Redis on :6379
```

## Load testing

Native (Linux/WSL, no Docker; needs `go` and a `redis-server` binary):

```bash
REDIS_SERVER=/path/to/redis-server bash scripts/bench-native.sh
# CLIENTS=2000 RATE=5000 DURATION=30s REPEATS=3 MODES="unique hot" are the defaults
```

Docker Compose (from WSL with Docker Desktop's WSL integration):

```bash
# Start the three Gatekeeper nodes and Redis shards, then run an open-loop
# rate sweep in the same Docker network. Results are saved under results/.
bash scripts/figures-run.sh

# Customize the sweep, duration per run, worker cap, or p99 threshold:
RATES="50 100 200 400 800 1200 1600 2000" DURATION=30s \
  REPEATS=3 WORKERS=500 P99_LIMIT_MS=12 bash scripts/figures-run.sh

# Containers are capped at 2 CPUs per gatekeeper and 4 for the loadgen, lowered
# automatically to the host's core count. Override them explicitly if needed:
GATEKEEPER_CPUS=1 LOADGEN_CPUS=2 bash scripts/figures-run.sh
```

The generator's `-rate` flag schedules arrivals independently of request
completion; reported p99 includes time spent waiting in its bounded queue.
Dropped arrivals and request errors make a rate unsustainable. The default
closed-loop mode remains available with `-rate=0`.

`-clients=N` (with `-rate`) models N independent virtual clients, each with its
own key and paced schedule; latency is charged from the scheduled send time.
The generator also scrapes each node's `/metrics` before and after a run and
reports server-side percentiles alongside the client-side ones.

## Configuration

| Env var | Default | Description |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `REDIS_ADDRS` | `localhost:6379` | Comma-separated Redis shard addrs |
| `FAILURE_POLICY` | `open` | `open` or `closed` |
| `DEFAULT_CAPACITY` | `100` | Tokens per bucket |
| `DEFAULT_REFILL_PER_SEC` | `0.0001` | Refill rate |
| `DEFAULT_TTL` | `1m` | Minimum idle expiry for a bucket key |
| `REDIS_TIMEOUT` | `100ms` | Per-request limiter deadline; on expiry the failure policy applies |
| `PPROF_ADDR` | `localhost:6060` | pprof listen address; set empty to disable |

## Profiling

The Redis client pool is configured with `PoolSize=100` and
`MinIdleConns=10`. This is a candidate tuning change, not a measured
optimization: a reproducible profile and before/after figures are still needed.
With Gatekeeper running natively, capture a 30-second CPU profile using:

```bash
go tool pprof -seconds=30 http://localhost:6060/debug/pprof/profile
```

| Metric | Before | After |
|---|---|---|
| p99 hot-key | pending profile run | pending profile run |
| Throughput | pending profile run | pending profile run |

## Limitations

- A single Redis failure loses bucket state for that shard; default policy is fail-open.
- Ring rebalancing is not online — adding a shard requires a rolling restart.
- No persistence: buckets reset if Redis restarts.