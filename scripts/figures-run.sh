#!/usr/bin/env bash
set -euo pipefail

OUT="${OUT:-/tmp/gatekeeper-figures}"
mkdir -p "$OUT"

echo "=== GATEKEEPER Figures Run ===" | tee "$OUT/summary.txt"
{
  echo "Hardware:  $(uname -m), $(nproc) cores, $(free -h | awk '/^Mem:/{print $2}') RAM"
  echo "Date:      $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Go:        $(go version)"
  echo "Note:      generator co-located with server; latency includes contention"
  echo ""
} | tee -a "$OUT/summary.txt"

run_scenario() {
  local mode="$1"
  echo "### Scenario: $mode" | tee -a "$OUT/summary.txt"
  for i in 1 2 3; do
    echo "--- Run $i ---" | tee -a "$OUT/summary.txt"
    go run ./cmd/loadgen \
      -mode="$mode" \
      -duration=60s \
      -workers=100 \
      -keys=500000 \
      2>&1 | tee -a "$OUT/summary.txt"
    echo "" | tee -a "$OUT/summary.txt"
  done
}

run_scenario "unique"
run_scenario "hot"

echo "=== Done. Median of each metric across the 3 runs goes in README. ===" \
  | tee -a "$OUT/summary.txt"