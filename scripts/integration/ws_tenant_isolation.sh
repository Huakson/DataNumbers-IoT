#!/usr/bin/env bash
#
# Verifies the WebSocket telemetry stream filters by tenant. Two tenants
# connect in parallel; a telemetry envelope tagged for tenant A must reach
# A's socket only, never B's. The publisher uses the NATS HTTP monitoring
# port — no, we publish via `docker compose exec nats nats pub`. Falls
# back to `nats` CLI inside the container if available.
#
# Usage: BASE=http://localhost:8088 bash scripts/integration/ws_tenant_isolation.sh

set -euo pipefail

BASE="${BASE:-http://localhost:8088}"
WS_BASE="${BASE/http/ws}"
STAMP="$(date +%s)"

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || { echo "missing dep: $1"; exit 2; }
}
need_cmd curl
need_cmd jq
need_cmd websocat

register_and_login() {
  local idx="$1"
  local email="ws+${idx}+${STAMP}@example.com"
  curl -fsS -X POST "$BASE/api/auth/register-user" \
    -H 'content-type: application/json' \
    -d "{\"name\":\"WS$idx\",\"email\":\"$email\",\"username\":\"ws${idx}${STAMP}\",\"password\":\"Smoke123!\",\"company_name\":\"WS$idx Co ${STAMP}\"}" >/dev/null
  curl -fsS -X POST "$BASE/api/auth/user/login" \
    -H 'content-type: application/json' \
    -d "{\"email\":\"$email\",\"password\":\"Smoke123!\"}" | jq -r '.data.token'
}

echo "== minting two tenant tokens =="
TOK_A=$(register_and_login a)
TOK_B=$(register_and_login b)

decode_tenant() {
  local tok="$1"
  local seg
  seg=$(printf '%s' "$tok" | awk -F. '{print $2}' | tr '_-' '/+')
  # Pad to multiple of 4
  local pad=$(( (4 - ${#seg} % 4) % 4 ))
  while [ $pad -gt 0 ]; do seg="${seg}="; pad=$((pad-1)); done
  printf '%s' "$seg" | base64 -d 2>/dev/null | jq -r '.data.tenant_id'
}

TENANT_A=$(decode_tenant "$TOK_A")
TENANT_B=$(decode_tenant "$TOK_B")
[ -n "$TENANT_A" ] && [ "$TENANT_A" != "null" ] || { echo "fail: tenant A null"; exit 1; }
[ -n "$TENANT_B" ] && [ "$TENANT_B" != "null" ] || { echo "fail: tenant B null"; exit 1; }
echo "  A=$TENANT_A"
echo "  B=$TENANT_B"

OUT_A="$(mktemp)"
OUT_B="$(mktemp)"
trap 'rm -f "$OUT_A" "$OUT_B"' EXIT

# Origin header must match gateway-emqx WS_ALLOWED_ORIGINS (default
# includes localhost:8080). The `=` syntax is required because -H
# would otherwise eat the URL positional argument (websocat quirk).
ORIGIN="${WS_ORIGIN:-http://localhost:8080}"
echo "== opening sockets =="
echo "  URL_A=$WS_BASE/api/stream?token=${TOK_A:0:20}..."
echo "  ORIGIN=$ORIGIN"
URL_A="$WS_BASE/api/stream?token=$TOK_A"
URL_B="$WS_BASE/api/stream?token=$TOK_B"
websocat --no-async-stdio -n -t --origin "$ORIGIN" "$URL_A" >"$OUT_A" 2>>"$OUT_A.err" </dev/null &
PID_A=$!
websocat --no-async-stdio -n -t --origin "$ORIGIN" "$URL_B" >"$OUT_B" 2>>"$OUT_B.err" </dev/null &
PID_B=$!
sleep 2

echo "== publishing telemetry tagged for A =="
ENV_FOR_A=$(jq -nc \
  --arg tenant "$TENANT_A" \
  --arg device "$(uuidgen | tr 'A-Z' 'a-z')" \
  --arg template "$(uuidgen | tr 'A-Z' 'a-z')" \
  --arg event "$(uuidgen | tr 'A-Z' 'a-z')" \
  --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  '{event_id:$event,device_id:$device,template_id:$template,tenant_id:$tenant,schema_version:1,topic:"smoke/temp",timestamp:$ts,payload:{temperature:42},metadata:{source:"ws-smoke"}}')

# Publish via one-shot nats-box on the same compose network. The official
# `natsio/nats-box` image bundles the `nats` CLI.
NET=$(docker network ls --format '{{.Name}}' | grep 'data-numbers-network' | head -1)
[ -n "$NET" ] || { echo "fail: data-numbers-network not found"; exit 1; }
docker run --rm --network "$NET" -i natsio/nats-box:latest \
  nats pub iot.telemetry.received "$ENV_FOR_A" -s nats://nats:4223 >/dev/null

sleep 2
kill "$PID_A" "$PID_B" 2>/dev/null || true
wait 2>/dev/null || true

if [ -s "$OUT_A.err" ]; then echo "A stderr: $(cat "$OUT_A.err")"; fi
if [ -s "$OUT_B.err" ]; then echo "B stderr: $(cat "$OUT_B.err")"; fi
rm -f "$OUT_A.err" "$OUT_B.err"

LEN_A=$(wc -c < "$OUT_A" | tr -d ' ')
LEN_B=$(wc -c < "$OUT_B" | tr -d ' ')
echo "  A received $LEN_A bytes"
echo "  B received $LEN_B bytes"

set +e
GREP_A=$(grep -c "tenant_id\":\"$TENANT_A" "$OUT_A" 2>/dev/null)
LEAKED_B=$(grep -c "tenant_id\":\"$TENANT_A" "$OUT_B" 2>/dev/null)
set -e
GREP_A=${GREP_A:-0}
LEAKED_B=${LEAKED_B:-0}

if [ "$GREP_A" -lt 1 ]; then
  echo "FAIL: tenant A did not receive its own message"
  cat "$OUT_A"
  exit 1
fi
if [ "$LEAKED_B" -gt 0 ]; then
  echo "FAIL: tenant B received A's telemetry — cross-tenant leak"
  cat "$OUT_B"
  exit 1
fi

echo "OK: tenant A got the message ($GREP_A), tenant B saw 0 of A's payloads"
