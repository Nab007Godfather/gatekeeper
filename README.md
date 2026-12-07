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
| Algorithm | **Token bucket, implemented as GCRA** | Same semantics as a token bucket, but the state is one integer per key (the time the bucket will be full again, in ns) instead of a `{tokens, ts}` hash: about half the Redis memory, and a denied request writes nothing |
| Precision | Exact integer-nanosecond state, arithmetic on the small `TAT - now` backlog | Lua doubles cannot hold Unix-ns exactly; working on the backlog keeps the count equal to the ideal token bucket and rounds only in the caller's disfavour (never over-admits) |
| Atomicity | **Lua script** (single `EVALSHA`) | Avoids `WATCH/MULTI` retries; refill + consume must be atomic across app nodes |
| Clock | **Redis `TIME`** inside the script | Removes cross-node clock skew from the correctness argument |
| Sharding | **Consistent hash ring**, 200 vnodes/node | Adding a node moves ~1/N keys; ring is deterministic across app instances |
| Failure mode | **fail-open** (default), configurable to fail-closed | Over-serving is usually better than blocking all traffic; metric `gatekeeper_failopen_total` tracks it |
| Shard failures | **Per-shard circuit breaker** (5 consecutive failures, 2 s cooldown, single half-open probe) | Without it, every request for a dead shard waits out the full Redis timeout. Once open, the shard's keys get the failure policy immediately while the other shards are unaffected; exported as `gatekeeper_breaker_state`, `_opened_total` and `_rejected_total` |
| Key expiry | `PX` = exact time until the bucket is full | An expired key and a full bucket are the same state, so expiry is lossless and keys live no longer than they carry information |
| Deny cache | Per-node cache of recent denials (`DENY_CACHE_SIZE`, default 65,536) | Repeat requests from a throttled key are rejected without a Redis round trip. An entry lives until `sent_at + retry_after`, which can never outlast the real wait, so it never denies a request Redis would allow |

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

### GCRA + deny cache: before/after (2026-12-01)

Old build (2-field hash token bucket, no cache) vs new build (integer GCRA +
deny cache), run back-to-back with `scripts/bench-native.sh` (`GK_SRC=` selects
the build; the load generator is the same). Same host as above. Perf phase
uses refill 10 tokens/s per key, so the 2,000 unique-key clients (2.5 req/s
each) are never throttled while the hot key is.

| Metric | Old | New | Change |
|---|---|---|---|
| Redis memory per bucket (`used_memory` delta, ~50k keys) | 253 B | 168 B | **-34%** |
| `MEMORY USAGE` of one bucket key | 104 B (listpack hash) | 80 B (int) | -23% |
| Redis script calls (perf phase, 2 rounds) | 815k / 928k | 504k / 432k | **-38% / -53%** |
| Redis writes (perf phase) | HSET+PEXPIRE per call | one SET per *allowed* call | **-70%** |
| Hot key: server p50 / p99 | 0.66 / 6-33 ms | **0.057 / 0.63-0.72 ms** | ~11x / sub-ms |
| Hot key: client p50 | 1.45 ms | 0.74 ms | -49% |
| Unique keys (all hit Redis): server p50 / p99 | 0.60 / 4-6 ms | 0.58-0.63 / 2-7 ms | unchanged |
| Rate accuracy, 3,333 tok/s, simulated (5,000 hits) | 1,683 of 1,686 | 1,686 of 1,686 | exact |
| Rate accuracy, 3 nodes, 50 tok/s, clean 20 s window | 1,099 of 1,100 | 1,099 of 1,100 | same |
| Over-admission in any run | none | none | - |
| Correctness (2,000 requests, capacity 100) | 100 allowed | 100 allowed | - |

The hot-key gain comes from the deny cache: ~440k of the ~450k hot-key
requests in a perf phase (3 runs) were answered locally (`gatekeeper_deny_cache_hits_total`). When nothing is
throttled, every request still needs one Redis round trip, so latency is set
by Redis, as before. Individual runs in both builds were hit by WSL host
stalls (thousands of fail-closed timeouts in one run each); those runs are
excluded from the ranges above and kept in `results/` (`*-B`, `*-B2`).
Accuracy is checked against the real first-send..last-response window
(`window_s` from the load generator), because host stalls stretch runs.

### Reproduced on a 4-core cloud VM (2026-12-07)

Same A/B, rerun on a 4-vCPU / 15 GiB GitHub Codespace (Linux 6.8 on Azure,
Redis 7.4.2, Go 1.27.3). As before, Redis, the gatekeepers and the load
generator all share one machine. Results: `results/2026-12-07T19-*-cs-*`.

| Metric | Old | New | Change |
|---|---|---|---|
| Correctness (2,000 concurrent requests, capacity 100) | 100 allowed | 100 allowed | exact in both |
| Accuracy (hot key, 50 tok/s, 20 s, ideal max 1,100) | 1,099 | 1,099 | exact in both |
| Redis memory per bucket (`used_memory` delta, 50k keys) | 232 B | **138 B** | **-41%** |
| `MEMORY USAGE` of one bucket key | 88 B (listpack hash) | 56 B (int) | -36% |
| Unique keys, 5,000 req/s: client p99 / server p99 | 5.03 / 2.73 ms | 4.86 / 2.66 ms | unchanged |
| Hot key, 5,000 req/s: server p50 / p99 | 0.31 / 2.91 ms | **0.051 / 0.35 ms** | **6x / 8x faster** |
| Hot key, 5,000 req/s: client p99 / p99.9 | 5.23 / 10.6-44.9 ms | **2.38 / 5.1-6.4 ms** | 2.2x faster |
| Redis script calls (950k requests) | 950,000 | **506,903** | **-47%** |
| Redis write commands | 1.9M (HSET + PEXPIRE) | **501,001** (SET) | **-74%** |
| Errors / drops (perf phase, 950k requests) | 0 / 0 | 0 / 0 | - |

Medians of 3 x 30 s runs with 2,000 virtual clients and refill 10 tok/s. The
deny cache answered 443,097 requests, exactly the 950,000 - 506,903 that never
reached Redis. Both builds allowed the same 399 / 301 / 301 hot-key requests,
so the cache never changed a decision.

**Docker Compose sweep on the same VM** (`results/2026-12-07T18-42-25-46171`,
3 Redis + 3 gatekeeper containers, refill 5 tok/s so unique keys are always
allowed): 2,000 clients, 1,000-6,000 req/s, **0 errors and 0 drops at every
rate**. Unique keys (every request hits Redis): client p99 1.8 ms at 1k,
3.2 ms at 4k, 6.3 ms at 5k, 9.5 ms at 6k. Hot key: client p99 2.2 ms /
server p99 0.30 ms at 5k. The hot key allowed 199 requests in the first run
and 103-104 in later ones (5 tok/s x (20 s + ~0.6 s between runs)), with no
over-admission. Above 4k req/s, unique-key latency is limited by 8
containers sharing 4 cores.

### Correctness

`scripts/verify-correctness.sh` — one key, capacity 100, near-zero refill,
2000 requests (100 in parallel) spread round-robin across the 3 nodes → exits
non-zero unless exactly 100 are allowed. Passed in the run above (100 allowed,
1,900 limited, 0 errors). In the same run, the 2,000 unique-key clients were
allowed 199,994 requests in total across warm-up and all runs: their combined
capacity of 2,000 x 100 plus a few refilled tokens, with no over-admission.

### Shard failover (circuit breaker)

`scripts/verify-failover.sh` sends 300 requests with distinct keys, stops one
Redis shard, sends 300 more, restarts the shard and sends 300 more (fail-open
policy). It fails unless every request returns 200, every gatekeeper opens its
breaker for the dead shard and fails calls fast, and every breaker closes
again after the shard is back. Native run on the laptop (2026-12-07):

| Phase (300 sequential requests over 3 nodes) | Breaker off | Breaker on |
|---|---|---|
| All shards up | 3.2 s | 3.0 s |
| One of 3 shards down | 11.6 s (**+8.4 s**) | 4.9 s (**+1.9 s**) |
| Breakers after recovery | - | closed on all 3 nodes |

With the breaker off, each of the ~100 requests for the dead shard waits for
the 100 ms Redis deadline. With it on, only the first 5 per node do; the
rest (20-30 per node) were failed fast (`gatekeeper_breaker_rejected_total`), so the
extra delay drops by 77% in this short test and approaches 100% the longer the
outage lasts.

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

CI (`.github/workflows/ci.yml`) runs on every push to `main`, on pull
requests and on demand: golangci-lint; `go vet` and race tests (unit and
integration, with a Redis service container); a Docker image build; and an
**end-to-end job** that starts the full Compose stack (3 Redis, 3 gatekeepers,
Prometheus) and runs `verify-correctness.sh` and `verify-failover.sh` against
it.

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
| `DENY_CACHE_SIZE` | `65536` | Max cached denials per node; `0` disables the cache |
| `REDIS_TIMEOUT` | `100ms` | Per-request limiter deadline; on expiry the failure policy applies |
| `BREAKER_THRESHOLD` | `5` | Consecutive failures (errors or timeouts) that open a shard's circuit breaker; `0` disables breakers |
| `BREAKER_COOLDOWN` | `2s` | How long an open breaker fails calls fast before one probe call is let through |
| `PPROF_ADDR` | `localhost:6060` | pprof listen address; set empty to disable |

## Profiling

CPU and allocation profiles of one gatekeeper node under the standard load
(3 Redis + 3 gatekeepers on WSL2, 2,000 virtual clients, 5,000 req/s total,
~1,667 req/s on the profiled node, 20 s profile). Raw profiles and the full
`pprof -top` output: `results/2026-12-07T20-10-profile/`.

| Where CPU goes (unique keys, every request reaches Redis) | Share of CPU |
|---|---|
| Socket syscalls, all callers (HTTP and Redis reads/writes) | 33% flat |
| Redis call (`EVALSHA`), almost all of it the socket write | 28% cumulative |
| HTTP response write and flush | 18% cumulative |
| Goroutine wake-ups (`futex`, scheduler) | 16% flat |
| JSON decode + encode | 11% cumulative |
| HTTP request read | 7% cumulative |
| Per-request deadline (`context.WithTimeout`) | 1.8% |
| Prometheus label lookups | 1.3% |
| Hash ring lookup | 0.8% |
| GCRA reply parsing, deny cache, breaker | < 0.5% each |

- **The limiter logic itself is negligible.** The cost is I/O: one HTTP round
  trip in and one Redis round trip out per request, each a pair of syscalls.
- **The deny cache cuts CPU by 39%** on a throttled key (14.7 s -> 9.0 s of
  CPU per 20 s), because `ShardedLimiter.Allow` drops from 4.67 s to 0.12 s.
- **Allocations** come mostly from `net/http` request parsing (~60% of bytes)
  and the per-request deadline context and timer (~16%); go-redis is ~10%.

Re-run with `PPROF_ADDR=localhost:6060` and, under load:

```bash
go tool pprof -top -cum http://localhost:6060/debug/pprof/profile?seconds=20
```

## Limitations

- A Redis shard failure loses that shard's bucket state. While it is down, its
  keys get the failure policy (fail-open by default); the circuit breaker only
  makes that fast, it does not fail over.
- Ring membership is static: adding a shard requires a rolling restart.
- No persistence: buckets reset (to full) if Redis restarts.
- Every gatekeeper uses the same policy (`DEFAULT_CAPACITY` /
  `DEFAULT_REFILL_PER_SEC`) for every key.

## Further improvements

1. **Redis high availability**: a replica per shard with Sentinel, or Redis
   Cluster, so a dead primary fails over instead of falling back to the
   failure policy.
2. **Runtime ring changes**: reload the shard list from config or service
   discovery instead of restarting. Moving keys is safe without migration
   because a missing key is a full bucket; the cost is at most one extra
   burst per moved key.
3. **Per-key or per-tier policies**, e.g. by route or API key, looked up from
   config or Redis instead of one global policy.
4. **Batch or gRPC endpoint**: JSON over HTTP/1.1 accounts for most of the
   non-Redis CPU (see Profiling) and adds ~0.5-1 ms of client latency. A
   binary protocol, or checking several keys per call, removes most of it.
5. **Redis auto-pipelining**: the profile shows each Redis call is its own
   socket write. A client that coalesces concurrent commands per connection
   (e.g. rueidis) would cut syscalls on the allowed path.
6. **Token leasing for hot allowed keys**: a node reserves a few tokens at
   once and hands them out locally, removing Redis calls on the allowed path
   at the cost of exactness (opt-in).
7. **Grafana dashboard and alerts** in the compose stack: deny rate, fail-open
   rate, breaker state, p99 and per-shard errors.
