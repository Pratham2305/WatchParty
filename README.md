# Watch Party

A Spring Boot backend for a synchronized "watch together" experience: create a party around VOD or LIVE content, invite viewers via shareable links, keep playback in sync with drift correction, track multi-device sessions, and stream reactions/chat in real time over Kafka and Server-Sent Events (SSE). Everything is stored in memory — there is no database.

> See [docs/DESIGN.md](docs/DESIGN.md) for architecture diagrams (current prototype & target multi-pod design), core flows, key trade-offs, and host-disconnect handling.

## Key features

- **Party & invite lifecycle** — subscriber-gated party creation, shareable invite tokens with link preview, guest joins, and clean shutdown (`410 Gone` after end).
- **Synchronized VOD & LIVE playback** — server-anchored timeline, versioned `PLAY`/`PAUSE`/`SEEK` transitions, `±750ms` drift correction, and `5s` live-edge lag.
- **Late joins & chat history** — join responses include the current `sync` payload (plus `lateJoin` tracking) and the last 50 chat messages (`recentChat`).
- **Multi-device sessions** — optional `X-Device-Id` tracking keeps one logical session per `(partyId, userId)` across devices and closes it only when the last device leaves.
- **Real-time social interactions** — reactions (6-emoji allow-list) and chat (max 280 chars) published through Kafka (`wp.interactions`), rate-limited (`5 / 5s`), and fanned out over SSE with 15s `:ping` heartbeats.
- **Metrics & attribution** — `GET /api/v1/metrics` computes participation, dwell time, interaction rate, and deduped 7-day subscription conversions.

## What is mocked

- **Catalog** — a hardcoded list of 2 VOD titles and 1 LIVE title (`WatchPartyService.CATALOG`). The LIVE title carries a simulated `broadcastStartMs` (60s before startup) so `/sync` returns the live-edge position even before the host presses `PLAY`.
- **CDN** — `manifestUrl` is a templated string (`https://cdn.example.test/{contentId}/master.m3u8`), not a real stream.
- **Share link** — `shareLink` is a templated URL (`https://watchparty.example.test/invite/{token}`), not a real frontend route.
- **Auth** — identity is trusted request headers (`X-User-Id`, `X-Subscribed`), no tokens or sessions.
- **Purchases** — `POST /api/v1/webhooks/subscription-purchased` is a stand-in for a real billing webhook.

## Quick start

**Prerequisites:** Java `21`, Docker (for local Kafka). Optional: `curl` and `jq` for the demo script.

```bash
docker compose up -d        # starts a single-broker Kafka (KRaft mode) on localhost:9092
./mvnw spring-boot:run       # starts the app on localhost:8080
./demo/demo.sh               # runs the end-to-end demo (requires curl + jq)
```

To run multiple instances against the same Kafka broker, set `INSTANCE_ID` so each pod gets its own consumer group (defaults to a random UUID):

```bash
INSTANCE_ID=pod-1 ./mvnw spring-boot:run
```

Run tests with:

```bash
./mvnw test
```

## Identity & device model (dev only)

- `X-User-Id`: required for every call except joining an invite.
- `X-Subscribed: true|false`: trusted as-is; only subscribers can create parties.
- **Assumption:** non-subscribed guests may watch a party when invited via a share token.
- Joining an invite without `X-User-Id` creates a guest with id `guest-<8 chars>`; the guest must send that id as `X-User-Id` on subsequent calls.
- `X-Device-Id` (optional) is tracked per session:
  - Accepted on party creation (`POST /api/v1/parties`) to register the host's device.
  - On party creation and invite join, a missing/blank header defaults to `"default"`.
  - A second device joining with the same `X-User-Id` stays inside the same active logical session (does not double-count `joins_total` or `unique_joiners`). `deviceCount` is returned on `JoinResponse` and `SyncPayload`.
  - On `POST /api/v1/parties/{id}/leave`, sending `X-Device-Id` removes only that device; the session closes, emits `presence` `"left"`, and closes the user's SSE streams only once the last device leaves. A missing/blank `X-Device-Id` ends the whole session immediately.
  - If a user previously left and joins again, a fresh session is created (recomputing `lateJoin`).

## Endpoints

All paths are under `/api/v1`.

| Method | Path | Who | Notes |
|---|---|---|---|
| GET | `/catalog/search?q=` | any | Filters the mock catalog |
| POST | `/parties` | subscriber | `{contentId, mode}`; optional `X-Device-Id`; host auto-joins (excluded from join metrics) |
| POST | `/parties/{id}/playback` | host | `{action, positionMs?}`; increments `version`; VOD `PLAY` without `positionMs` resumes from paused/expected position; `400` on LIVE pause/seek, missing `SEEK` `positionMs`, or out-of-bounds VOD `positionMs`; `409` if ended |
| GET | `/parties/{id}/sync?clientPositionMs=` | participant | Current/expected position, `version`, `deviceCount`, and drift correction |
| POST | `/parties/{id}/end` | host | Idempotent; ends the party, clears devices, closes sessions, emits `party.ended`, and completes all SSE streams |
| GET | `/invites/{token}` | any | Invite preview; counts as a link preview; `410` if ended |
| POST | `/invites/{token}/join` | any | `{displayName}`; optional `X-Device-Id`; returns `sync`, `deviceCount`, and `recentChat` (last 50 messages); emits `presence` `"joined"` on new logical session; `410` if ended |
| POST | `/parties/{id}/leave` | participant | Optional `X-Device-Id`; closes session & user SSE streams when last device leaves (or immediately if header omitted) |
| POST | `/parties/{id}/reactions` | participant | `{emoji}` (`👍`, `❤️`, `😂`, `😮`, `😢`, `🔥`); rate-limited (`429` above 5 interactions/5s per user per party); `503` if Kafka is unreachable |
| POST | `/parties/{id}/chat` | participant | `{text}`, max 280 chars; shares the 5/5s rate limit (`429`); `503` if Kafka is unreachable |
| GET | `/parties/{id}/events` | participant | SSE stream (`playback`, `presence`, `reaction`, `chat`, `party.ended`) with 15s `:ping` heartbeat comments, immediate `playback` snapshot, and clean close on full leave or `party.ended` |
| POST | `/webhooks/subscription-purchased` | any (demo) | `{userId, planId}`; deduplicated by `(userId, planId)` |
| GET | `/metrics` | any | KPIs (host excluded from join counts/shares; `conversion_rate` numerator counts only non-subscribed joiners) |

## Playback versioning

`PlaybackState` and `SyncPayload` include a monotonically increasing `version` incremented on every `PLAY`, `PAUSE`, or `SEEK` transition. Clients should discard any SSE event or sync response whose `version` is older than the latest version they have applied.

## Assumptions and limitations

- **In-memory storage & unbounded growth:** all state is lost on restart, and ended parties, sessions, chat history (capped at 50 per party), and rate-limit windows are never evicted. Party/playback/session state is not shared across instances (though Kafka fan-out already uses per-instance consumer groups via `INSTANCE_ID`).
- **Per-user SSE streams:** `GET /api/v1/events` is keyed by `X-User-Id` (not `X-Device-Id`), so SSE streams close only when a user's last device leaves or when the party ends.
- **Non-subscribed guests:** assumed allowed to watch via invite link without purchasing a subscription.
- **No real auth:** `X-Subscribed` and `X-User-Id` are trusted as-is.
- **Mode matching:** `mode` in `POST /api/v1/parties` must match the catalog entry, or `400` is returned.
- **Disconnect without leave:** closing a browser/app without calling `/leave` is not reflected in presence or dwell time (dead SSE connections are only cleaned up via the 15s heartbeat).
- **Guest conversion attribution:** a guest who later subscribes under a new `userId` is not attributed in `subscription_conversions`.
- **Invite hygiene:** invites have no expiry, revocation, or participant cap.
- **Display names:** stored in memory per `(partyId, userId)`; the host's display name defaults to its `userId`.
- **SSE replay:** no full event replay buffer; joiners receive the last 50 chat messages in `JoinResponse.recentChat`, and clients call `/sync` after reconnect.
- **Kafka scope & fail-fast:** Kafka is used only for reactions and chat (playback and presence go directly over SSE). Consumer `group-id` is `watchparty-${INSTANCE_ID:${random.uuid}}` so every instance fans out all interactions to its local SSE clients. Producer `max.block.ms: 2500`, `request.timeout.ms: 2000`, and `delivery.timeout.ms: 2500` ensure Kafka outages fail fast with `503` without delivering "failed" messages later on background retry.

## Design documentation

See [docs/DESIGN.md](docs/DESIGN.md) for:

- Current single-node architecture vs. target multi-pod production architecture (Mermaid diagrams).
- End-to-end flows (create/play, multi-device & late join, leave/end, Kafka → SSE, metrics).
- Key trade-offs (SSE vs. WebSockets, server-anchored sync, monotonic `version`, hard `SEEK` vs. rate nudging).
- Scaling playback beyond a single node and the planned host-disconnect grace period.
