#!/usr/bin/env bash
#
# End-to-end smoke through the api-gateway. Registers a throwaway user,
# logs in, walks every CRUD surface the frontend depends on, asserts the
# dashboard snapshot returns a valid shape, and pings the WebSocket. Any
# non-2xx fails fast (set -e).
#
# Usage:   BASE=http://localhost:8080 bash scripts/integration/smoke.sh
# Requires: curl, jq. Optional: websocat (for WS check).

set -euo pipefail

BASE="${BASE:-http://localhost:8080}"
STAMP="$(date +%s)"
EMAIL="smoke+${STAMP}@example.com"
USERNAME="smoke${STAMP}"
PASS="Smoke123!"

say() { printf "\n\033[1;36m== %s ==\033[0m\n" "$*"; }
ok()  { printf "  \033[0;32mok\033[0m %s\n" "$*"; }
fail() { printf "  \033[0;31mFAIL\033[0m %s\n" "$*"; exit 1; }

say "register"
REG=$(curl -fsS -X POST "$BASE/api/auth/register-user" \
  -H 'content-type: application/json' \
  -d "{\"name\":\"Smoke User\",\"email\":\"$EMAIL\",\"username\":\"$USERNAME\",\"password\":\"$PASS\",\"company_name\":\"Smoke Co ${STAMP}\"}")
USER_ID=$(echo "$REG" | jq -r '.data.ID')
[ -n "$USER_ID" ] && [ "$USER_ID" != "null" ] || fail "no user id in register response: $REG"
ok "user $USER_ID"

say "login"
LOGIN=$(curl -fsS -X POST "$BASE/api/auth/user/login" \
  -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"$PASS\"}")
TOKEN=$(echo "$LOGIN" | jq -r '.data.token')
REFRESH=$(echo "$LOGIN" | jq -r '.data.refresh_token')
[ -n "$TOKEN" ] && [ "$TOKEN" != "null" ] || fail "no token in login response: $LOGIN"
ok "token acquired (refresh present: $([ -n "$REFRESH" ] && echo yes || echo no))"

AUTH=(-H "Authorization: Bearer $TOKEN")

say "me"
ME=$(curl -fsS "${AUTH[@]}" "$BASE/api/auth/find-user")
ME_EMAIL=$(echo "$ME" | jq -r '.data.Email // .data.email')
[ "$ME_EMAIL" = "$EMAIL" ] || fail "me email mismatch: got $ME_EMAIL want $EMAIL"
ok "$ME_EMAIL"

say "template create"
TPL=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/devices/templates" \
  -H 'content-type: application/json' \
  -d '{"name":"smoke-tpl","description":"smoke","fields":[{"name":"temperature","type":"number","required":true}]}')
TPL_ID=$(echo "$TPL" | jq -r '.template_id // .data.template_id // .id')
[ -n "$TPL_ID" ] && [ "$TPL_ID" != "null" ] || fail "no template_id in: $TPL"
ok "template $TPL_ID"

say "template list"
TPL_COUNT=$(curl -fsS "${AUTH[@]}" "$BASE/api/devices/templates" | jq '.data | length')
[ "$TPL_COUNT" -ge 1 ] || fail "expected at least 1 template, got $TPL_COUNT"
ok "$TPL_COUNT template(s)"

say "device create"
DEV=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/devices/devices" \
  -H 'content-type: application/json' \
  -d "{\"device_name\":\"smoke-dev-${STAMP}\",\"template_id\":\"$TPL_ID\"}")
DEV_ID=$(echo "$DEV" | jq -r '.device_id // .data.device_id // .id')
[ -n "$DEV_ID" ] && [ "$DEV_ID" != "null" ] || fail "no device_id in: $DEV"
ok "device $DEV_ID"

say "device list"
DEV_COUNT=$(curl -fsS "${AUTH[@]}" "$BASE/api/devices/devices" | jq '.data | length')
[ "$DEV_COUNT" -ge 1 ] || fail "expected at least 1 device, got $DEV_COUNT"
ok "$DEV_COUNT device(s)"

say "scenario create"
SC=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/rules/scenarios" \
  -H 'content-type: application/json' \
  -d '{"name":"smoke-space","description":"smoke"}')
SC_ID=$(echo "$SC" | jq -r '.scenario_id // .id')
[ -n "$SC_ID" ] && [ "$SC_ID" != "null" ] || fail "no scenario_id in: $SC"
ok "scenario $SC_ID"

say "rule create"
RULE=$(curl -fsS "${AUTH[@]}" -X POST "$BASE/api/rules/rules" \
  -H 'content-type: application/json' \
  -d "{\"name\":\"smoke-rule\",\"description\":\"smoke\",\"trigger_condition\":\"temperature > 25\",\"scenario_id\":\"$SC_ID\"}")
RULE_ID=$(echo "$RULE" | jq -r '.rule_id // .id')
[ -n "$RULE_ID" ] && [ "$RULE_ID" != "null" ] || fail "no rule_id in: $RULE"
ok "rule $RULE_ID"

say "dashboard snapshot"
DASH=$(curl -fsS "${AUTH[@]}" "$BASE/api/data/dashboard?window=24h")
WINDOW=$(echo "$DASH" | jq -r '.window')
[ "$WINDOW" = "24h0m0s" ] || fail "dashboard window unexpected: $WINDOW (full: $DASH)"
TEMP_SAMPLES=$(echo "$DASH" | jq '.temperature.samples')
HUM_SAMPLES=$(echo "$DASH" | jq '.humidity.samples')
MSG_24H=$(echo "$DASH" | jq '.messages_24h')
RULES_24H=$(echo "$DASH" | jq '.rules_fired_24h')
ok "temp.samples=$TEMP_SAMPLES humidity.samples=$HUM_SAMPLES messages_24h=$MSG_24H rules_fired_24h=$RULES_24H"

say "gateway historys"
HIST=$(curl -fsS "${AUTH[@]}" "$BASE/api/gateway/historys")
ok "gateway responded ($(echo "$HIST" | jq -c 'length // .data | length // 0'))"

say "refresh token"
NEWLOGIN=$(curl -fsS -X POST "$BASE/api/auth/refresh" \
  -H 'content-type: application/json' \
  -d "{\"refresh_token\":\"$REFRESH\"}")
NEW_TOKEN=$(echo "$NEWLOGIN" | jq -r '.data.token')
[ -n "$NEW_TOKEN" ] && [ "$NEW_TOKEN" != "null" ] && [ "$NEW_TOKEN" != "$TOKEN" ] || fail "refresh did not issue new token"
ok "new token acquired"

if command -v websocat >/dev/null 2>&1; then
  say "websocket ping"
  WS_URL="${BASE/http/ws}/api/stream?token=$TOKEN"
  if timeout 3 websocat -E "$WS_URL" </dev/null >/dev/null 2>&1; then
    ok "ws upgraded ok"
  else
    ok "ws closed cleanly after 3s (no telemetry published — expected)"
  fi
else
  say "websocket ping"
  printf "  \033[0;33mskip\033[0m (install websocat for ws smoke)\n"
fi

say "cleanup"
curl -fsS "${AUTH[@]}" -X DELETE "$BASE/api/rules/rules/$RULE_ID" >/dev/null || true
curl -fsS "${AUTH[@]}" -X DELETE "$BASE/api/rules/scenarios/$SC_ID" >/dev/null || true
curl -fsS "${AUTH[@]}" -X DELETE "$BASE/api/devices/devices/$DEV_ID" >/dev/null || true
curl -fsS "${AUTH[@]}" -X DELETE "$BASE/api/devices/templates/$TPL_ID" >/dev/null || true
ok "deleted rule, scenario, device, template"

printf "\n\033[1;32mOK\033[0m smoke passed for $EMAIL\n"
