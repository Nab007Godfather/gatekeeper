#!/usr/bin/env bash
# Failover check for the per-shard circuit breaker (fail-open policy).
#
# 1. Sends N requests with distinct keys: all must be 200.
# 2. Stops one Redis shard and sends N more: all must still be 200 (fail-open),
#    every gatekeeper must have opened its breaker for that shard, and calls
#    must have been failed fast (gatekeeper_breaker_rejected_total > 0).
# 3. Restarts the shard, waits for the cooldown and sends N more: all must be
#    200 and every breaker for the shard must be closed again.
#
# Defaults target the Docker Compose stack (scripts/docker-compose.yml).
# STOP_CMD / START_CMD / SHARD_LABEL let it drive a native stack instead.
set -euo pipefail

COMPOSE=(docker compose -f scripts/docker-compose.yml)
read -r -a URLS <<< "${GATEKEEPER_URLS:-http://localhost:8081 http://localhost:8082 http://localhost:8083}"
SHARD="${SHARD:-redis-2}"
SHARD_LABEL="${SHARD_LABEL:-$SHARD:6379}" # shard name as gatekeeper sees it
STOP_CMD="${STOP_CMD:-${COMPOSE[*]} stop $SHARD}"
START_CMD="${START_CMD:-${COMPOSE[*]} start $SHARD}"
PING_CMD="${PING_CMD:-${COMPOSE[*]} exec -T $SHARD redis-cli ping}"
COOLDOWN_S="${COOLDOWN_S:-2}" # BREAKER_COOLDOWN of the gatekeepers
N="${N:-300}"

fail() { echo "FAIL: $*" >&2; exit 1; }

# send LABEL: sends N requests round-robin over the nodes; prints
# "<non-200 count> <seconds>".
send() {
  local start end bad
  start=$(date +%s.%N)
  bad=$(for ((i = 0; i < N; i++)); do
    curl -s -o /dev/null -w '%{http_code}\n' -m 5 \
      -d "{\"key\":\"failover-$1-$i\"}" "${URLS[$((i % ${#URLS[@]}))]}/v1/allow" || echo 000
  done | tr -d '\r' | grep -vc '^200$' || true)
  end=$(date +%s.%N)
  echo "$bad $(awk -v a="$start" -v b="$end" 'BEGIN { printf "%.2f", b - a }')"
}

# metric URL NAME: value of NAME{shard="SHARD_LABEL"} on one node (0 if absent).
metric() {
  curl -s "$1/metrics" | tr -d '\r' |
    awk -v m="$2{shard=\"$SHARD_LABEL\"}" '$1 == m { v = $2 } END { print v + 0 }'
}

echo "Failover check: shard=$SHARD_LABEL nodes=${#URLS[@]} requests/phase=$N"

read -r bad secs < <(send before)
echo "  shard up:        non-200=$bad time=${secs}s"
[[ "$bad" == 0 ]] || fail "requests failed before the shard was stopped"

eval "$STOP_CMD" >/dev/null
read -r bad secs < <(send down)
echo "  shard down:      non-200=$bad time=${secs}s"
[[ "$bad" == 0 ]] || fail "fail-open did not keep requests at 200 while the shard was down"
rejected=0
for u in "${URLS[@]}"; do
  opened=$(metric "$u" gatekeeper_breaker_opened_total)
  state=$(metric "$u" gatekeeper_breaker_state)
  r=$(metric "$u" gatekeeper_breaker_rejected_total)
  echo "    $u: breaker opened=$opened state=$state rejected=$r"
  awk -v v="$opened" 'BEGIN { exit !(v >= 1) }' || fail "$u never opened its breaker"
  rejected=$(awk -v a="$rejected" -v b="$r" 'BEGIN { print a + b }')
done
awk -v v="$rejected" 'BEGIN { exit !(v > 0) }' || fail "no calls were failed fast"

eval "$START_CMD" >/dev/null
for ((i = 0; i < 30; i++)); do
  eval "$PING_CMD" 2>/dev/null | grep -q PONG && break
  sleep 1
done
sleep "$((COOLDOWN_S + 1))"
read -r bad secs < <(send after)
echo "  shard restarted: non-200=$bad time=${secs}s"
[[ "$bad" == 0 ]] || fail "requests failed after the shard came back"
for u in "${URLS[@]}"; do
  state=$(metric "$u" gatekeeper_breaker_state)
  echo "    $u: breaker state=$state"
  [[ "$state" == 0 ]] || fail "$u breaker did not close after recovery"
done
echo PASS
