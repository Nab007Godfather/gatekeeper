#!/usr/bin/env bash
set -euo pipefail

COMPOSE=(docker compose -f scripts/docker-compose.yml)
RATES="${RATES:-50 100 200 400 800 1200 1600 2000 3000 4000}"
DURATION="${DURATION:-20s}"
REPEATS="${REPEATS:-3}"
WORKERS="${WORKERS:-500}"
P99_LIMIT_MS="${P99_LIMIT_MS:-12}"
# CLIENTS>0 switches loadgen to the virtual-client model (one key per client).
CLIENTS="${CLIENTS:-0}"
# Docker rejects a CPU limit above the host's core count, so cap the compose
# defaults (2 per gatekeeper, 4 for loadgen) at what this machine has.
host_cpus="$(docker info --format '{{.NCPU}}' 2>/dev/null || nproc)"
export GATEKEEPER_CPUS="${GATEKEEPER_CPUS:-$((host_cpus < 2 ? host_cpus : 2))}"
export LOADGEN_CPUS="${LOADGEN_CPUS:-$((host_cpus < 4 ? host_cpus : 4))}"
read -r -a rate_list <<< "$RATES"
memory_total=""
if command -v free >/dev/null 2>&1; then
  memory_total="$(free -h | awk '/^Mem:/{print $2}')"
fi
if [[ -z "$memory_total" ]]; then
  memory_total="unavailable"
fi

if [[ -z "${rate_list[*]}" || ! "$REPEATS" =~ ^[1-9][0-9]*$ || ! "$WORKERS" =~ ^[1-9][0-9]*$ ]] ||
  ((REPEATS % 2 == 0)); then
  echo "ERROR: RATES must be non-empty; REPEATS must be a positive odd integer; WORKERS must be positive" >&2
  exit 2
fi
if ! awk -v value="$P99_LIMIT_MS" 'BEGIN { exit !(value > 0) }'; then
  echo "ERROR: P99_LIMIT_MS must be positive" >&2
  exit 2
fi
for rate in "${rate_list[@]}"; do
  if ! awk -v value="$rate" 'BEGIN { exit !(value > 0) }'; then
    echo "ERROR: every offered rate must be positive" >&2
    exit 2
  fi
done

STAMP="$(date -u +%Y-%m-%dT%H-%M-%S)-$$"
OUT="results/$STAMP"
mkdir -p "$OUT"
SUMMARY="$OUT/summary.txt"

echo "=== GATEKEEPER Open-Loop Figures Run ===" | tee "$SUMMARY"
{
  echo "Date:         $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Generator Go: go1.27.2 (container image)"
  echo "Rates:        ${rate_list[*]} req/s"
  echo "Duration:     $DURATION per run"
  echo "Repeats:      $REPEATS"
  echo "Workers:      $WORKERS"
  echo "Clients:      $CLIENTS"
  echo "p99 limit:    ${P99_LIMIT_MS} ms"
  echo "Network:      load generator and Gatekeeper share the Compose network"
  echo "Host:         $(uname -m), $(nproc) cores, $memory_total RAM"
  echo "CPU caps:     gatekeeper=${GATEKEEPER_CPUS} each, loadgen=${LOADGEN_CPUS}"
  echo "Policy:       capacity=${DEFAULT_CAPACITY:-100} refill=${DEFAULT_REFILL_PER_SEC:-0.0001}/s"
  echo ""
} | tee -a "$SUMMARY"

"${COMPOSE[@]}" up -d --build gatekeeper-1 gatekeeper-2 gatekeeper-3
"${COMPOSE[@]}" build loadgen

ready=false
for _ in {1..60}; do
  if curl -fsS http://localhost:8081/healthz >/dev/null; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  echo "ERROR: Gatekeeper did not become healthy on localhost:8081" | tee -a "$SUMMARY" >&2
  exit 1
fi

extract_metric() {
  local metric="$1"
  # Leading space so "p99_ms" does not match "server_p99_ms".
  sed -nE "s/^result .* ${metric}=([^ ]+).*/\\1/p"
}

warmup_rate="${rate_list[0]}"
echo "### Warm-up: 10s at $warmup_rate req/s (unique keys)" | tee -a "$SUMMARY"
if output=$("${COMPOSE[@]}" run --rm loadgen \
  "-targets=http://gatekeeper-1:8080,http://gatekeeper-2:8080,http://gatekeeper-3:8080" \
  "-mode=unique" \
  "-rate=$warmup_rate" \
  "-duration=10s" \
  "-workers=$WORKERS" \
  "-keys=500000" 2>&1); then
  status=0
else
  status=$?
fi
printf '%s\n' "$output" | tee -a "$SUMMARY"
warmup_dropped="$(printf '%s\n' "$output" | extract_metric dropped)"
warmup_errors="$(printf '%s\n' "$output" | extract_metric errors)"
if ((status != 0)) || [[ -z "$warmup_dropped" || -z "$warmup_errors" ]] ||
  ((warmup_dropped != 0)) || ((warmup_errors != 0)); then
  echo "ERROR: warm-up failed or dropped/failed requests" | tee -a "$SUMMARY" >&2
  exit 1
fi

for mode in unique hot; do
  echo "### Scenario: $mode" | tee -a "$SUMMARY"
  best_rate=0
  best_throughput=0
  for rate in "${rate_list[@]}"; do
    p99_values=()
    throughput_values=()
    sustainable=true
    echo "--- Offered rate: $rate req/s ---" | tee -a "$SUMMARY"
    for ((run = 1; run <= REPEATS; run++)); do
      echo "--- Run $run/$REPEATS ---" | tee -a "$SUMMARY"
      if output=$("${COMPOSE[@]}" run --rm loadgen \
        "-targets=http://gatekeeper-1:8080,http://gatekeeper-2:8080,http://gatekeeper-3:8080" \
        "-mode=$mode" \
        "-rate=$rate" \
        "-duration=$DURATION" \
        "-workers=$WORKERS" \
        "-keys=500000" \
        "-clients=$CLIENTS" 2>&1); then
        status=0
      else
        status=$?
      fi
      printf '%s\n' "$output" | tee -a "$SUMMARY"

      p99="$(printf '%s\n' "$output" | extract_metric p99_ms)"
      throughput="$(printf '%s\n' "$output" | extract_metric throughput_rps)"
      dropped="$(printf '%s\n' "$output" | extract_metric dropped)"
      errors="$(printf '%s\n' "$output" | extract_metric errors)"
      if [[ -z "$p99" || -z "$throughput" || -z "$dropped" || -z "$errors" ]]; then
        echo "ERROR: missing result metrics at $rate req/s" | tee -a "$SUMMARY" >&2
        exit 1
      fi
      p99_values+=("$p99")
      throughput_values+=("$throughput")
      if ((status != 0)) || ((dropped != 0)) || ((errors != 0)); then
        sustainable=false
      fi
    done

    median_p99="$(printf '%s\n' "${p99_values[@]}" | sort -n | sed -n "$(( (REPEATS + 1) / 2 ))p")"
    median_throughput="$(printf '%s\n' "${throughput_values[@]}" | sort -n | sed -n "$(( (REPEATS + 1) / 2 ))p")"
    printf 'Median at %s req/s: throughput=%s req/s, p99=%s ms\n' \
      "$rate" "$median_throughput" "$median_p99" | tee -a "$SUMMARY"
    if [[ "$sustainable" == true ]] && awk -v p99="$median_p99" -v limit="$P99_LIMIT_MS" 'BEGIN { exit !(p99 <= limit) }'; then
      best_rate="$rate"
      best_throughput="$median_throughput"
    else
      echo "Stopped: this rate exceeded the p99 limit or had dropped/failed requests." | tee -a "$SUMMARY"
      break
    fi
    echo "" | tee -a "$SUMMARY"
  done
  printf 'Maximum sustainable %s rate at p99 <= %s ms: %s offered req/s (%s completed req/s)\n\n' \
    "$mode" "$P99_LIMIT_MS" "$best_rate" "$best_throughput" | tee -a "$SUMMARY"
done

echo "Run details saved to $SUMMARY"
