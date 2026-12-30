#!/usr/bin/env bash
# Demo script for the Watch Party backend. Requires: curl, jq.
# Run after `docker compose up -d` and `./mvnw spring-boot:run`.
set -euo pipefail

BASE="http://localhost:8080/api/v1"
LOG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VIEWER_A_LOG="$LOG_DIR/viewerA.log"
SSE_PID=""

cleanup() {
  if [ -n "$SSE_PID" ]; then
    kill "$SSE_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

step() {
  echo
  echo "=== $1 ==="
}

fail() {
  echo "FAIL: $1" >&2
  exit 1
}

assert_eq() {
  local label="$1" actual="$2" expected="$3"
  if [ "$actual" != "$expected" ]; then
    fail "$label (expected '$expected', got '$actual')"
  fi
  echo "OK: $label = $actual"
}

assert_ge() {
  local label="$1" actual="$2" min="$3"
  if [ "$actual" -lt "$min" ]; then
    fail "$label (expected >= $min, got '$actual')"
  fi
  echo "OK: $label = $actual (>= $min)"
}

# Performs curl and captures HTTP status in LAST_STATUS and body in LAST_BODY.
req() {
  local tmp
  tmp="$(mktemp)"
  LAST_STATUS="$(curl -s -o "$tmp" -w "%{http_code}" "$@")"
  LAST_BODY="$(cat "$tmp")"
  rm -f "$tmp"
}

assert_status() {
  local label="$1" expected="$2"
  shift 2
  req "$@"
  if [ "$LAST_STATUS" != "$expected" ]; then
    fail "$label (expected HTTP $expected, got $LAST_STATUS): $LAST_BODY"
  fi
}

echo "Checking server is up at $BASE ..."
if ! curl -s -o /dev/null --max-time 3 "$BASE/metrics"; then
  fail "server not reachable at $BASE. Start it with ./mvnw spring-boot:run"
fi
echo "Server is up."

METRICS_START="$(curl -s "$BASE/metrics")"
PREVIEWS_START="$(echo "$METRICS_START" | jq -r .link_previews)"
REACTIONS_START="$(echo "$METRICS_START" | jq -r .reactions_total)"
CHAT_START="$(echo "$METRICS_START" | jq -r .chat_total)"
JOINS_START="$(echo "$METRICS_START" | jq -r .joins_total)"

# 1. Search the catalog.
step "1. Search the catalog"
assert_status "catalog search" 200 "$BASE/catalog/search?q=heist"
echo "$LAST_BODY" | jq .
assert_eq "catalog match contentId" "$(echo "$LAST_BODY" | jq -r '.[0].contentId')" "mv-001"

# 2. Host creates a VOD party.
step "2. Host creates a VOD party"
assert_status "create VOD party" 201 -X POST "$BASE/parties" \
  -H "X-User-Id: host1" -H "X-Subscribed: true" -H "Content-Type: application/json" \
  -d '{"contentId":"mv-001","mode":"VOD"}'
echo "$LAST_BODY" | jq .
PARTY_ID="$(echo "$LAST_BODY" | jq -r .partyId)"
SHARE_TOKEN="$(echo "$LAST_BODY" | jq -r .shareToken)"
echo "Share token: $SHARE_TOKEN"

# 2b. Preview invite link.
step "2b. Preview invite link"
assert_status "preview invite" 200 "$BASE/invites/$SHARE_TOKEN"
echo "$LAST_BODY" | jq .
assert_eq "preview status" "$(echo "$LAST_BODY" | jq -r .status)" "ACTIVE"

# 3. Host sends PLAY at 0. Wait 3 seconds.
step "3. Host sends PLAY at 0, then wait 3s"
assert_status "host PLAY" 200 -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" \
  -d '{"action":"PLAY","positionMs":0}'
echo "$LAST_BODY" | jq .
assert_eq "playback version after PLAY" "$(echo "$LAST_BODY" | jq -r .version)" "1"
sleep 3

# 4. viewerA joins via the token; start SSE stream in background.
step "4. viewerA joins via invite token"
assert_status "viewerA join" 200 -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-User-Id: viewerA" -H "X-Subscribed: false" -H "Content-Type: application/json" \
  -d '{"displayName":"Viewer A"}'
echo "$LAST_BODY" | jq .

: > "$VIEWER_A_LOG"
curl -N -s "$BASE/parties/$PARTY_ID/events" -H "X-User-Id: viewerA" >> "$VIEWER_A_LOG" 2>&1 &
SSE_PID=$!
echo "Started viewerA SSE stream (pid $SSE_PID) -> $VIEWER_A_LOG"

# 5. Wait 5 seconds, then an anonymous guest joins with no X-User-Id.
step "5. Wait 5s, then anonymous guest joins"
sleep 5
assert_status "guest join" 200 -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-Subscribed: false" -H "Content-Type: application/json" \
  -d '{"displayName":"Guest"}'
echo "$LAST_BODY" | jq .
GUEST_ID="$(echo "$LAST_BODY" | jq -r .userId)"
GUEST_POS="$(echo "$LAST_BODY" | jq -r .sync.expectedPositionMs)"
echo "Generated guest id: $GUEST_ID"
assert_ge "guest expectedPositionMs" "$GUEST_POS" 7000

# 6. Reactions and chat (goes through Kafka -> SSE).
step "6. Host reaction + chat, viewerA reaction"
assert_status "host reaction" 202 -X POST "$BASE/parties/$PARTY_ID/reactions" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"emoji":"🔥"}'
assert_status "host chat" 202 -X POST "$BASE/parties/$PARTY_ID/chat" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"text":"hello"}'
assert_status "viewerA reaction" 202 -X POST "$BASE/parties/$PARTY_ID/reactions" \
  -H "X-User-Id: viewerA" -H "Content-Type: application/json" -d '{"emoji":"😂"}'

# 7. PAUSE then SEEK; check correction and inspect SSE log AFTER playback updates.
step "7. Host PAUSE, then SEEK to 90000; sync with clientPositionMs=5000"
assert_status "host PAUSE" 200 -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"PAUSE"}'
echo "$LAST_BODY" | jq .
assert_eq "playback version after PAUSE" "$(echo "$LAST_BODY" | jq -r .version)" "2"

assert_status "host SEEK" 200 -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"SEEK","positionMs":90000}'
echo "$LAST_BODY" | jq .
assert_eq "playback version after SEEK" "$(echo "$LAST_BODY" | jq -r .version)" "3"

assert_status "viewerA sync" 200 "$BASE/parties/$PARTY_ID/sync?clientPositionMs=5000" -H "X-User-Id: viewerA"
echo "$LAST_BODY" | jq .
assert_eq "correction action" "$(echo "$LAST_BODY" | jq -r .correction.action)" "SEEK"
assert_eq "correction targetMs" "$(echo "$LAST_BODY" | jq -r .correction.targetMs)" "90000"

sleep 1
echo "--- viewerA.log (after PAUSE and SEEK) ---"
cat "$VIEWER_A_LOG"
grep -q "event:chat" "$VIEWER_A_LOG" || fail "viewerA.log missing chat event (is Kafka running?)"
grep -q "event:reaction" "$VIEWER_A_LOG" || fail "viewerA.log missing reaction event"
grep -q '"version":3' "$VIEWER_A_LOG" || fail "viewerA.log missing playback version 3"

# 8. viewerA joins again from a second device.
step "8. viewerA joins again with X-Device-Id: tv (same session expected)"
METRICS_BEFORE="$(curl -s "$BASE/metrics" | jq -r .joins_total)"
assert_status "viewerA TV rejoin" 200 -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-User-Id: viewerA" -H "X-Subscribed: false" -H "X-Device-Id: tv" -H "Content-Type: application/json" \
  -d '{"displayName":"Viewer A (TV)"}'
echo "$LAST_BODY" | jq .
METRICS_AFTER="$(curl -s "$BASE/metrics" | jq -r .joins_total)"
assert_eq "joins_total unchanged on 2nd device" "$METRICS_AFTER" "$METRICS_BEFORE"
assert_eq "deviceCount" "$(echo "$LAST_BODY" | jq -r .deviceCount)" "2"
assert_eq "recentChat count" "$(echo "$LAST_BODY" | jq -r '.recentChat | length')" "1"

# 9. Host ends the party.
step "9. Host ends the party"
assert_status "host end party" 200 -X POST "$BASE/parties/$PARTY_ID/end" -H "X-User-Id: host1"
sleep 1
echo "--- party.ended line from viewerA.log ---"
grep -A1 "party.ended" "$VIEWER_A_LOG" || fail "viewerA.log missing party.ended event"
kill "$SSE_PID" 2>/dev/null || true
SSE_PID=""

# 10. Subscription webhook for viewerA.
step "10. Subscription webhook for viewerA"
assert_status "subscription webhook" 200 -X POST "$BASE/webhooks/subscription-purchased" \
  -H "Content-Type: application/json" \
  -d '{"userId":"viewerA","planId":"plan-basic"}'

# 11. Print metrics and assert deltas.
step "11. GET /metrics"
assert_status "get metrics" 200 "$BASE/metrics"
echo "$LAST_BODY" | jq .
assert_eq "link_previews delta" "$(( $(echo "$LAST_BODY" | jq -r .link_previews) - PREVIEWS_START ))" "1"
assert_eq "joins_total delta" "$(( $(echo "$LAST_BODY" | jq -r .joins_total) - JOINS_START ))" "2"
assert_eq "reactions_total delta" "$(( $(echo "$LAST_BODY" | jq -r .reactions_total) - REACTIONS_START ))" "2"
assert_eq "chat_total delta" "$(( $(echo "$LAST_BODY" | jq -r .chat_total) - CHAT_START ))" "1"
echo "$LAST_BODY" | jq -e '.interaction_rate <= 1.0 and .conversion_rate <= 1.0' >/dev/null \
  || fail "interaction_rate or conversion_rate exceeded 1.0"

# Optional: LIVE party.
step "Optional: LIVE party sync check"
assert_status "create LIVE party" 201 -X POST "$BASE/parties" \
  -H "X-User-Id: host1" -H "X-Subscribed: true" -H "Content-Type: application/json" \
  -d '{"contentId":"live-001","mode":"LIVE"}'
echo "$LAST_BODY" | jq .
LIVE_PARTY_ID="$(echo "$LAST_BODY" | jq -r .partyId)"
assert_status "LIVE PLAY" 200 -X POST "$BASE/parties/$LIVE_PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"PLAY"}'
sleep 6
assert_status "LIVE sync" 200 "$BASE/parties/$LIVE_PARTY_ID/sync" -H "X-User-Id: host1"
echo "$LAST_BODY" | jq .
LIVE_POS="$(echo "$LAST_BODY" | jq -r .expectedPositionMs)"
echo "LIVE expected position (55s + server uptime since simulated broadcast start): $LIVE_POS"
assert_ge "LIVE expectedPositionMs" "$LIVE_POS" 55000

echo
echo "Demo complete — all assertions passed."
