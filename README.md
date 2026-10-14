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
| Key TTL | `PEXPIRE` on the bucket key | Idle buckets are garbage-collected |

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

Hardware: **<fill in>** — generator co-located with server, so latency
includes generator contention. Median of 3 × 60 s runs.

| Scenario | Allowed | Limited | Errors | Throughput (req/s) | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|---|---|---|
| Unique-key | | | | | | | | |
| Hot-key | | | | | | | | |

### Correctness

`scripts/verify-correctness.sh` — one key, capacity 100, near-zero refill,
2000 concurrent requests across 3 nodes → **exactly 100 allowed**, else exits non-zero.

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

```bash
# unique-key
go run ./cmd/loadgen -mode=unique -duration=60s -workers=100 -keys=500000

# hot-key
go run ./cmd/loadgen -mode=hot -duration=60s -workers=100 -hot-key=hot:1
```

## Configuration

| Env var | Default | Description |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `REDIS_ADDRS` | `localhost:6379` | Comma-separated Redis shard addrs |
| `FAILURE_POLICY` | `open` | `open` or `closed` |
| `DEFAULT_CAPACITY` | `100` | Tokens per bucket |
| `DEFAULT_REFILL_PER_SEC` | `0.0001` | Refill rate |
| `DEFAULT_TTL` | `1m` | Bucket key TTL |

## Optimization log

Bottleneck found with `pprof`: **Redis connection pool exhaustion** under
100 concurrent workers (`go-redis` default `PoolSize=10`).
Fix: `PoolSize=100`, `MinIdleConns=10`.

| Metric | Before | After |
|---|---|---|
| p99 hot-key | ___ ms | ___ ms |
| Throughput | ___ req/s | ___ req/s |

## Limitations

- A single Redis failure loses bucket state for that shard; default policy is fail-open.
- Ring rebalancing is not online — adding a shard requires a rolling restart.
- No persistence: buckets reset if Redis restarts.