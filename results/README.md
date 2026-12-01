# Benchmark results

**Current figures:** `2026-12-01T13-18-10-native/` (native WSL2 run of
`scripts/bench-native.sh`; summarised in the top-level README). Everything
below describes the older Docker Desktop attempts.

Before 2026-12-01 there were no valid performance figures. The historical attempts in this
directory report zero handled requests and only errors, so they are not valid
measurements and must not be used as results. The current environment has no
running Docker daemon, so the three-node/three-shard deployment and benchmarks
could not be rerun here.

The Windows Docker client could not connect to its Linux engine, and the WSL
environment used by the benchmark script had no `docker` command. Thus the
Compose deployment and a colocated open-loop run were not possible, and no
maximum sustainable rate or limiter bottleneck can be reported.

Run `bash scripts/figures-run.sh` once Docker Desktop is running. It builds the
load generator as a Compose service, keeps it on the Gatekeeper/Redis network,
warms the service for 10 seconds, and sweeps a fixed arrival rate for unique
and hot keys. By default, each rate gets three 20-second runs; the sweep stops
at the first rate with p99 above 12 ms or any dropped/failed requests. Set
`RATES`, `DURATION`, `REPEATS`, `WORKERS`, and `P99_LIMIT_MS` to adjust the run.

The generator measures scheduled-arrival-to-response latency (including queue
delay), drains each run before reporting throughput, and consumes response
bodies to preserve HTTP keep-alive connections. These are harness corrections,
not evidence of a limiter performance improvement. The recorded host is an HP
Laptop 15s-eq2xxx, AMD Ryzen 5 5500U (6 cores / 12 threads), 8 GiB RAM; it is
not a performance result.

The existing correctness note records a historical pass (100/100 allowed out
of 2000 concurrent); rerun `scripts/verify-correctness.sh` before treating it
as verification of the current code.