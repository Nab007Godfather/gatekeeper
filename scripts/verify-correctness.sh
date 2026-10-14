#!/usr/bin/env bash
# Verifies that a single key with capacity=100 and near-zero refill
# allows exactly 100 requests out of thousands of concurrent attempts.
# Exits non-zero on mismatch.
set -euo pipefail

GATEKEEPER_URL="${GATEKEEPER_URL:-http://localhost:8081}"
KEY="correctness-$(date +%s)-$$"
CAPACITY=100
CONCURRENT=2000
PARALLEL=100

echo "Correctness check"
echo "  target:     $GATEKEEPER_URL"
echo "  key:        $KEY"
echo "  capacity:   $CAPACITY"
echo "  concurrent: $CONCURRENT (parallel=$PARALLEL)"

# Fire CONCURRENT requests in parallel, collect HTTP codes.
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

seq 1 "$CONCURRENT" | xargs -P "$PARALLEL" -I{} \
  curl -s -o /dev/null -w "%{http_code}\n" \
    -X POST "$GATEKEEPER_URL/v1/allow" \
    -H "Content-Type: application/json" \
    -d "{\"key\":\"$KEY\",\"cost\":1}" \
  > "$tmp"

allowed=$(grep -c "^200$" "$tmp" || true)
limited=$(grep -c "^429$" "$tmp" || true)
errors=$(grep -vc -e "^200$" -e "^429$" "$tmp" || true)

echo "  allowed:    $allowed"
echo "  limited:    $limited"
echo "  errors:     $errors"

if [ "$errors" -ne 0 ]; then
  echo "FAIL: $errors unexpected responses" >&2
  exit 1
fi
if [ "$allowed" -ne "$CAPACITY" ]; then
  echo "FAIL: expected exactly $CAPACITY allowed, got $allowed" >&2
  exit 1
fi

echo "PASS"