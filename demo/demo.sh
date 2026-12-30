#!/usr/bin/env bash
# Demo script for the Watch Party backend. Requires: curl, jq.
# Run after `docker compose up -d` and `./mvnw spring-boot:run`.
set -uo pipefail

BASE="http://localhost:8080/api/v1"
LOG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VIEWER_A_LOG="$LOG_DIR/viewerA.log"

step() {
  echo
  echo "=== $1 ==="
}

echo "Checking server is up at $BASE ..."
if ! curl -s -o /dev/null -w "" --max-time 3 "$BASE/metrics"; then
  echo "ERROR: server not reachable at $BASE. Start it with ./mvnw spring-boot:run" >&2
  exit 1
fi
echo "Server is up."

# 1. Search the catalog.
step "1. Search the catalog"
curl -s "$BASE/catalog/search?q=heist" | jq .

# 2. Host creates a VOD party.
step "2. Host creates a VOD party"
CREATE_RESP=$(curl -s -X POST "$BASE/parties" \
  -H "X-User-Id: host1" -H "X-Subscribed: true" -H "Content-Type: application/json" \
  -d '{"contentId":"mv-001","mode":"VOD"}')
echo "$CREATE_RESP" | jq .
PARTY_ID=$(echo "$CREATE_RESP" | jq -r .partyId)
SHARE_TOKEN=$(echo "$CREATE_RESP" | jq -r .shareToken)
echo "Share token: $SHARE_TOKEN"

# 3. Host sends PLAY at 0. Wait 3 seconds.
step "3. Host sends PLAY at 0, then wait 3s"
curl -s -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" \
  -d '{"action":"PLAY","positionMs":0}' | jq .
sleep 3

# 4. viewerA joins via the token; start SSE stream in background.
step "4. viewerA joins via invite token"
JOIN_A_RESP=$(curl -s -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-User-Id: viewerA" -H "X-Subscribed: false" -H "Content-Type: application/json" \
  -d '{"displayName":"Viewer A"}')
echo "$JOIN_A_RESP" | jq .

: > "$VIEWER_A_LOG"
curl -N -s "$BASE/parties/$PARTY_ID/events" -H "X-User-Id: viewerA" >> "$VIEWER_A_LOG" 2>&1 &
SSE_PID=$!
echo "Started viewerA SSE stream (pid $SSE_PID) -> $VIEWER_A_LOG"

# 5. Wait 5 seconds, then an anonymous guest joins with no X-User-Id.
step "5. Wait 5s, then anonymous guest joins"
sleep 5
GUEST_RESP=$(curl -s -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-Subscribed: false" -H "Content-Type: application/json" \
  -d '{"displayName":"Guest"}')
echo "$GUEST_RESP" | jq .
GUEST_ID=$(echo "$GUEST_RESP" | jq -r .userId)
echo "Generated guest id: $GUEST_ID"
echo "Expected position (approx 8000): $(echo "$GUEST_RESP" | jq -r .sync.expectedPositionMs)"

# 6. Reactions and chat.
step "6. Host reaction + chat, viewerA reaction"
curl -s -X POST "$BASE/parties/$PARTY_ID/reactions" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"emoji":"🔥"}' | jq .
curl -s -X POST "$BASE/parties/$PARTY_ID/chat" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"text":"hello"}' | jq .
curl -s -X POST "$BASE/parties/$PARTY_ID/reactions" \
  -H "X-User-Id: viewerA" -H "Content-Type: application/json" -d '{"emoji":"😂"}' | jq .
sleep 1
echo "--- viewerA.log ---"
cat "$VIEWER_A_LOG"

# 7. PAUSE then SEEK; check correction.
step "7. Host PAUSE, then SEEK to 90000; sync with clientPositionMs=5000"
curl -s -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"PAUSE"}' | jq .
curl -s -X POST "$BASE/parties/$PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"SEEK","positionMs":90000}' | jq .
SYNC_RESP=$(curl -s "$BASE/parties/$PARTY_ID/sync?clientPositionMs=5000" -H "X-User-Id: viewerA")
echo "$SYNC_RESP" | jq .
echo "Correction (expect SEEK to 90000): $(echo "$SYNC_RESP" | jq -c .correction)"

# 8. viewerA joins again from a second device.
step "8. viewerA joins again with X-Device-Id: tv (same session expected)"
METRICS_BEFORE=$(curl -s "$BASE/metrics" | jq -r .joins_total)
REJOIN_RESP=$(curl -s -X POST "$BASE/invites/$SHARE_TOKEN/join" \
  -H "X-User-Id: viewerA" -H "X-Subscribed: false" -H "X-Device-Id: tv" -H "Content-Type: application/json" \
  -d '{"displayName":"Viewer A (TV)"}')
echo "$REJOIN_RESP" | jq .
METRICS_AFTER=$(curl -s "$BASE/metrics" | jq -r .joins_total)
if [ "$METRICS_BEFORE" = "$METRICS_AFTER" ]; then
  echo "Same session returned: joins_total unchanged ($METRICS_BEFORE)"
else
  echo "WARNING: joins_total changed ($METRICS_BEFORE -> $METRICS_AFTER), expected same session"
fi
echo "deviceCount (expect 2): $(echo "$REJOIN_RESP" | jq -r .deviceCount)"
echo "recentChat count (expect 1): $(echo "$REJOIN_RESP" | jq -r '.recentChat | length')"

# 9. Host ends the party.
step "9. Host ends the party"
curl -s -X POST "$BASE/parties/$PARTY_ID/end" -H "X-User-Id: host1" | jq .
sleep 1
echo "--- party.ended line from viewerA.log ---"
grep -A1 "party.ended" "$VIEWER_A_LOG" || cat "$VIEWER_A_LOG"
kill "$SSE_PID" 2>/dev/null

# 10. Subscription webhook for viewerA.
step "10. Subscription webhook for viewerA"
curl -s -X POST "$BASE/webhooks/subscription-purchased" \
  -H "Content-Type: application/json" \
  -d '{"userId":"viewerA","planId":"plan-basic"}' | jq .

# 11. Print metrics.
step "11. GET /metrics"
curl -s "$BASE/metrics" | jq .

# Optional: LIVE party.
step "Optional: LIVE party sync check"
LIVE_RESP=$(curl -s -X POST "$BASE/parties" \
  -H "X-User-Id: host1" -H "X-Subscribed: true" -H "Content-Type: application/json" \
  -d '{"contentId":"live-001","mode":"LIVE"}')
echo "$LIVE_RESP" | jq .
LIVE_PARTY_ID=$(echo "$LIVE_RESP" | jq -r .partyId)
curl -s -X POST "$BASE/parties/$LIVE_PARTY_ID/playback" \
  -H "X-User-Id: host1" -H "Content-Type: application/json" -d '{"action":"PLAY"}' | jq .
sleep 6
LIVE_SYNC=$(curl -s "$BASE/parties/$LIVE_PARTY_ID/sync" -H "X-User-Id: host1")
echo "$LIVE_SYNC" | jq .
echo "LIVE expected position (55s + server uptime since simulated broadcast start): $(echo "$LIVE_SYNC" | jq -r .expectedPositionMs)"

echo
echo "Demo complete."
