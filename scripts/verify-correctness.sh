#!/usr/bin/env bash
# Verifies that a single key with capacity=100 and near-zero refill
# allows exactly 100 requests out of thousands of concurrent attempts.
# Exits non-zero on mismatch.
set -euo pipefail

# Space-separated; requests are spread round-robin across every node so the
# check exercises cross-node atomicity, not just a single instance.
GATEKEEPER_URLS="${GATEKEEPER_URLS:-http://localhost:8081 http://localhost:8082 http://localhost:8083}"
read -r -a urls <<< "$GATEKEEPER_URLS"
KEY="correctness-$(date +%s)-$$"
CAPACITY=100
CONCURRENT=2000
PARALLEL=100

echo "Correctness check"
echo "  targets:    ${urls[*]}"
echo "  key:        $KEY"
echo "  capacity:   $CAPACITY"
echo "  concurrent: $CONCURRENT (parallel=$PARALLEL)"

if ! responses=$(for ((i = 0; i < CONCURRENT; i++)); do echo "${urls[i % ${#urls[@]}]}"; done |
  xargs -P "$PARALLEL" -I{} \
  curl -s -o /dev/null -w "%{http_code}\n" \
    -X POST "{}/v1/allow" \
    -H "Content-Type: application/json" \
    -d "{\"key\":\"$KEY\",\"cost\":1}"); then
  echo "FAIL: request batch failed" >&2
  exit 1
fi

allowed=0
limited=0
errors=0
received=0
while IFS= read -r status; do
  received=$((received + 1))
  status="${status%$'\r'}" # Windows curl ends lines with \r\n
  case "$status" in
    200) allowed=$((allowed + 1)) ;;
    429) limited=$((limited + 1)) ;;
    *) errors=$((errors + 1)) ;;
  esac
done <<< "$responses"

if [ "$received" -lt "$CONCURRENT" ]; then
  errors=$((errors + CONCURRENT - received))
fi

echo "  allowed:    $allowed"
echo "  limited:    $limited"
echo "  errors:     $errors"
echo "  responses:  $received"

if [ "$errors" -ne 0 ]; then
  echo "FAIL: $errors unexpected responses" >&2
  exit 1
fi
if [ "$allowed" -ne "$CAPACITY" ]; then
  echo "FAIL: expected exactly $CAPACITY allowed, got $allowed" >&2
  exit 1
fi

echo "PASS"