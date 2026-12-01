#!/usr/bin/env bash
# Native (no Docker) benchmark on Linux/WSL: 3 Redis shards, 3 gatekeeper
# nodes and the virtual-client load generator on one host.
#
#   REDIS_SERVER=/path/to/redis-server bash scripts/bench-native.sh
#
# Phases (PHASES, default "correctness memory perf"):
#   correctness  2000 requests on one key over 3 nodes; exactly CAPACITY allowed
#   memory       MEM_KEYS (50000) fresh keys; Redis bytes per key
#   perf         CLIENTS (2000) virtual clients at RATE (5000) req/s,
#                DURATION (30s) x REPEATS (3) for each of MODES ("unique hot")
#   accuracy     one hot key under ACC_RATE (2000) req/s from ACC_CLIENTS (200)
#                clients for ACC_DURATION (20s); compares allowed requests with
#                DEFAULT_CAPACITY + DEFAULT_REFILL_PER_SEC * duration. Run it with
#                a real refill rate, e.g. DEFAULT_REFILL_PER_SEC=50 PHASES=accuracy.
#
# GK_SRC builds gatekeeper from another source tree (e.g. an older version)
# while the load generator always comes from this tree, for A/B comparisons.
set -euo pipefail

REDIS_SERVER="${REDIS_SERVER:-redis-server}"
REDIS_CLI="${REDIS_CLI:-$(dirname "$(command -v "$REDIS_SERVER")")/redis-cli}"
PHASES="${PHASES:-correctness memory perf}"
CLIENTS="${CLIENTS:-2000}"
RATE="${RATE:-5000}"
DURATION="${DURATION:-30s}"
REPEATS="${REPEATS:-3}"
MODES="${MODES:-unique hot}"
MEM_KEYS="${MEM_KEYS:-50000}"
ACC_CLIENTS="${ACC_CLIENTS:-200}"
ACC_RATE="${ACC_RATE:-2000}"
ACC_DURATION="${ACC_DURATION:-20}"
LABEL="${LABEL:-native}"
# Cap Go threads per process so 7 processes do not oversubscribe the host.
GK_GOMAXPROCS="${GK_GOMAXPROCS:-2}"
LG_GOMAXPROCS="${LG_GOMAXPROCS:-4}"

command -v "$REDIS_SERVER" >/dev/null || { echo "redis-server not found; set REDIS_SERVER" >&2; exit 2; }
[[ -x "$REDIS_CLI" ]] || { echo "redis-cli not found; set REDIS_CLI" >&2; exit 2; }
command -v go >/dev/null || { echo "go not found" >&2; exit 2; }

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GK_SRC="${GK_SRC:-$ROOT}"
WORK="$(mktemp -d)"
STAMP="$(date -u +%Y-%m-%dT%H-%M-%S)-$LABEL"
OUT="$ROOT/results/$STAMP"
SUMMARY="$OUT/summary.txt"
mkdir -p "$OUT"
pids=()

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "Building binaries..."
(cd "$GK_SRC" && go build -o "$WORK/gatekeeper" ./cmd/gatekeeper)
(cd "$ROOT" && go build -o "$WORK/loadgen" ./cmd/loadgen)

for i in 1 2 3; do
  "$REDIS_SERVER" --port "700$i" --save "" --appendonly no --daemonize no \
    --dir "$WORK" --logfile "$WORK/redis-$i.log" &
  pids+=($!)
done
for i in 1 2 3; do
  GOMAXPROCS="$GK_GOMAXPROCS" HTTP_ADDR="127.0.0.1:808$i" PPROF_ADDR="" FAILURE_POLICY=closed \
    REDIS_ADDRS="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003" \
    "$WORK/gatekeeper" >"$WORK/gatekeeper-$i.log" 2>&1 &
  pids+=($!)
done

for _ in {1..50}; do
  if curl -fsS http://127.0.0.1:8081/healthz >/dev/null 2>&1 &&
    curl -fsS http://127.0.0.1:8082/healthz >/dev/null 2>&1 &&
    curl -fsS http://127.0.0.1:8083/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

TARGETS="http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083"
loadgen() { GOMAXPROCS="$LG_GOMAXPROCS" "$WORK/loadgen" -targets="$TARGETS" "$@" 2>&1 || true; }
rcli() { "$REDIS_CLI" -p "$1" "${@:2}"; }
used_memory() { rcli "$1" INFO memory | tr -d '\r' | awk -F: '/^used_memory:/{print $2}'; }

{
  echo "=== GATEKEEPER native benchmark ($LABEL) ==="
  echo "Date:      $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Host:      $(uname -sr), $(nproc) cores, $(free -h | awk '/^Mem:/{print $2}') RAM"
  echo "Redis:     $("$REDIS_SERVER" --version | awk '{print $3}') x3 (no persistence)"
  echo "Go:        $(go version | awk '{print $3}')"
  echo "Gatekeeper source: $GK_SRC"
  echo "Procs:     GOMAXPROCS gatekeeper=$GK_GOMAXPROCS loadgen=$LG_GOMAXPROCS"
  echo "Policy:    capacity=${DEFAULT_CAPACITY:-100} refill=${DEFAULT_REFILL_PER_SEC:-0.0001}/s, fail-closed"
  echo "Phases:    $PHASES"
  echo
} | tee "$SUMMARY"

for phase in $PHASES; do
  case "$phase" in
  correctness)
    echo "### Correctness (2000 requests over 3 nodes)" | tee -a "$SUMMARY"
    GATEKEEPER_URLS="http://127.0.0.1:8081 http://127.0.0.1:8082 http://127.0.0.1:8083" \
      bash "$ROOT/scripts/verify-correctness.sh" 2>&1 | tee -a "$SUMMARY" || true
    for p in 7001 7002 7003; do rcli $p FLUSHALL >/dev/null; done
    echo | tee -a "$SUMMARY"
    ;;
  memory)
    echo "### Memory: $MEM_KEYS fresh keys" | tee -a "$SUMMARY"
    before=0
    for p in 7001 7002 7003; do before=$((before + $(used_memory $p))); done
    loadgen -mode=fresh -clients=500 -rate="$((MEM_KEYS / 10))" -duration=10s | grep '^result' | tee -a "$SUMMARY"
    after=0 keys=0
    for p in 7001 7002 7003; do
      after=$((after + $(used_memory $p)))
      keys=$((keys + $(rcli $p DBSIZE | tr -d '\r')))
    done
    sample="$(rcli 7001 RANDOMKEY | tr -d '\r')"
    echo "keys=$keys used_memory_delta=$((after - before)) bytes_per_key=$(((after - before) / (keys > 0 ? keys : 1)))" | tee -a "$SUMMARY"
    echo "sample key '$sample': encoding=$(rcli 7001 OBJECT ENCODING "$sample" | tr -d '\r') memory_usage=$(rcli 7001 MEMORY USAGE "$sample" | tr -d '\r')" | tee -a "$SUMMARY"
    for p in 7001 7002 7003; do rcli $p FLUSHALL >/dev/null; done
    echo | tee -a "$SUMMARY"
    ;;
  perf)
    for p in 7001 7002 7003; do rcli $p CONFIG RESETSTAT >/dev/null; done
    echo "### Warm-up (10s)" | tee -a "$SUMMARY"
    loadgen -clients="$CLIENTS" -rate="$RATE" -duration=10s -mode=unique | grep '^result\|^error' | tee -a "$SUMMARY"
    echo | tee -a "$SUMMARY"
    for mode in $MODES; do
      echo "### Scenario: $mode ($CLIENTS clients, $RATE req/s)" | tee -a "$SUMMARY"
      for ((run = 1; run <= REPEATS; run++)); do
        echo "--- Run $run/$REPEATS ---" | tee -a "$SUMMARY"
        loadgen -clients="$CLIENTS" -rate="$RATE" -duration="$DURATION" -mode="$mode" | tee -a "$SUMMARY"
      done
      echo | tee -a "$SUMMARY"
    done
    echo "### Redis commands executed during warm-up + perf (all shards)" | tee -a "$SUMMARY"
    for p in 7001 7002 7003; do rcli $p INFO commandstats | tr -d '\r' | grep -E '^cmdstat_(evalsha|eval|get|set|hset|hmset|hmget|pexpire|time):'; done |
      awk -F'[:=,]' '{c[$1] += $3} END {for (k in c) print k, c[k]}' | sort | tee -a "$SUMMARY"
    echo "### Deny-cache hits (per node)" | tee -a "$SUMMARY"
    for p in 8081 8082 8083; do
      curl -fsS "http://127.0.0.1:$p/metrics" | grep '^gatekeeper_deny_cache_hits_total' || echo "n/a (not in this build)"
    done | tee -a "$SUMMARY"
    echo | tee -a "$SUMMARY"
    ;;
  accuracy)
    cap="${DEFAULT_CAPACITY:-100}" refill="${DEFAULT_REFILL_PER_SEC:-0.0001}"
    echo "### Accuracy: hot key, $ACC_CLIENTS clients, $ACC_RATE req/s, ${ACC_DURATION}s" | tee -a "$SUMMARY"
    out="$(loadgen -mode=hot -hot-key="acc-$RANDOM" -clients="$ACC_CLIENTS" -rate="$ACC_RATE" -duration="${ACC_DURATION}s")"
    printf '%s\n' "$out" | grep '^result\|^allowed\|^error\|^window' | tee -a "$SUMMARY"
    allowed="$(printf '%s\n' "$out" | sed -nE 's/^allowed=([0-9]+).*/\1/p')"
    errs="$(printf '%s\n' "$out" | sed -nE 's/^allowed=.* errors=([0-9]+).*/\1/p')"
    window="$(printf '%s\n' "$out" | sed -nE 's/^window_s=(.*)/\1/p')"
    # Ideal = capacity + refill over the real first-send..last-response window,
    # not the nominal duration (a host stall can stretch or shrink the window).
    # Errors (fail-closed timeouts) may have consumed tokens without a 200.
    awk -v a="$allowed" -v e="$errs" -v c="$cap" -v r="$refill" -v w="$window" 'BEGIN {
      ideal = c + r * w
      printf "allowed=%d errors=%d window=%.3fs ideal_max=%.1f error=%+.2f%%\n", a, e, w, ideal, (a - ideal) / ideal * 100
    }' | tee -a "$SUMMARY"
    echo | tee -a "$SUMMARY"
    ;;
  *)
    echo "unknown phase $phase" >&2
    exit 2
    ;;
  esac
done

echo "Saved $SUMMARY"
