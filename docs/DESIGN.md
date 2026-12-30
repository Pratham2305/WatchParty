# Design

## Current Architecture (Single-Node Prototype)

```mermaid
flowchart LR
    Client -->|REST| Controller[WatchPartyController]
    Controller --> Service[WatchPartyService]
    Controller --> Interaction[InteractionService]
    Controller --> Metrics[MetricsService]
    Service --> Sse[SseRegistry]
    Interaction -->|produce| Kafka[(wp.interactions)]
    Kafka -->|consume per-instance group| Listener[InteractionListener]
    Listener --> Metrics
    Listener --> Service
    Listener --> Sse
    Sse -->|SSE stream + 15s ping| Client
```

## Target Production Architecture (Multi-Pod)

```mermaid
flowchart LR
    Client -->|HTTPS / SSE| LB[Load Balancer]
    LB --> PodA[Watch Party Pod A]
    LB --> PodB[Watch Party Pod B]

    PodA --> Auth[JWT Auth]
    PodA --> PG[(PostgreSQL: parties, invites, sessions)]
    PodA --> Redis[(Redis: playback state, presence TTL, rate limits)]
    PodA --> Kafka[(Kafka: wp.interactions, wp.playback)]
    PodB --> PG
    PodB --> Redis
    PodB --> Kafka

    Kafka -->|shared group: persist/metrics| Worker[Analytics & Persistence Worker]
    Worker --> PG
    Kafka -->|per-pod group: broadcast| PodA
    Kafka -->|per-pod group: broadcast| PodB

    Client -->|HLS / DASH| CDN[CDN Live Edge / VOD]
```

> [!NOTE]
> In this single-node prototype, `InteractionListener` updates `MetricsService` directly. When scaling to multiple pods with per-instance consumer groups (`watchparty-${INSTANCE_ID}`), metrics and persistence move off each pod listener into a **single shared consumer group** (or analytics pipeline) so events are never double-counted across pods.

## Core Flows

1. **Create and play.** Subscriber calls `POST /api/v1/parties` (optionally with `X-Device-Id`). `WatchPartyService` creates a `Party` and `Playback` (`version = 0`, `PAUSED`), registers the host's device in the host `Session` (excluded from join KPIs). For `LIVE`, `streamStartMs` comes from the catalog item's `broadcastStartMs`, so `/sync` is accurate even before the host presses `PLAY`. Every state mutation runs under `synchronized (party)` and `synchronized (playback)`, increments `version`, and broadcasts `playback` over SSE after releasing locks.
2. **Join, multi-device, and late join.** `POST /api/v1/invites/{token}/join` synchronizes on `party`. Active sessions reuse the logical `Session` and add the normalized `X-Device-Id` (default `"default"`); sessions that previously left are replaced with a fresh `Session`. `JoinResponse` returns `sync` (with `version` and `deviceCount`), `deviceCount`, and the last 50 chat messages (`recentChat`). New logical sessions emit `presence` `"joined"` over SSE.
3. **Leave and end.** `POST /api/v1/parties/{id}/leave` removes the specified `X-Device-Id` (or clears all devices if the header is omitted). When `deviceIds` becomes empty, `leftAt` is recorded, `presence` `"left"` is broadcast, and that user's SSE streams are completed. `POST /api/v1/parties/{id}/end` marks `ENDED`, clears devices, closes all open sessions, emits `party.ended`, and completes all party emitters.
4. **Reactions and chat (Kafka → SSE).** `InteractionService` checks participation, validates the payload, enforces an in-memory sliding-window rate limit (5 interactions / 5s per `(partyId, userId)` → `429`), and publishes to `wp.interactions` keyed by `partyId` (3s broker ack timeout → `503`). `InteractionListener` consumes via the per-instance group, updates `MetricsService`, appends chat messages to the party's bounded 50-message deque, and fans out over `SseRegistry`.
5. **Metrics and conversion.** `MetricsService` holds viewer `Session` references (excluding the host session). `conversion_rate` counts only non-subscribed joiners in both numerator and denominator (7-day attribution window, deduped by `(userId, planId)`), guaranteeing `conversion_rate <= 1.0`.

## Key Trade-Offs

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Real-time transport | **SSE** | WebSockets | Party events are overwhelmingly server → client; commands are simple stateless REST calls that get standard HTTP status codes (`400`, `403`, `429`, `503`). SSE works cleanly over HTTP/2 and standard proxies. |
| Timeline sync | **Server-anchored timestamp** (`anchorPositionMs`, `anchorAtMs`, `now`) | Continuous host heartbeats | Eliminates heartbeat chatter and host clock skew; clients can always compute expected position with a single anchor plus wall clock. |
| Ordering / stale events | **Monotonic `version` on playback** | Wall-clock timestamps only | Concurrent or delayed SSE frames/sync responses can arrive out of order; clients simply drop anything with `version < latestApplied`. |
| Drift correction | **Hard `SEEK` outside ±750ms** | Playback-rate nudging (`0.95x`/`1.05x`) | Simpler state machine and deterministic testability for a compact backend; players typically layer rate nudging locally for small drifts before falling back to hard seek. |

## Why Playback Bypasses Kafka (and How It Scales)

In single-node mode, every SSE emitter lives in the same JVM as `WatchPartyService`, so broadcasting playback and presence directly avoids a Kafka hop and keeps latency minimal while reactions/chat demonstrate Kafka fan-out.

When scaling horizontally across multiple pods:
- Each pod writes playback mutations to Redis (using CAS/Lua on `version`) or Postgres, then publishes the versioned `PlaybackState` event onto a `wp.playback` Kafka topic.
- Every pod consumes `wp.playback` via its per-pod consumer group and broadcasts to its local SSE clients.
- Clients keep deduplicating/dropping stale frames via `version`.

## Host-Disconnect Grace Period (Production Design)

Today there is no host-offline watchdog. In production:
1. Clients send periodic presence pings that refresh a Redis key (`presence:{partyId}:{hostId}`) with a short TTL (e.g., 30s).
2. On host disconnect / TTL expiry, record `host_disconnected_at` in PostgreSQL (and optionally pause VOD playback).
3. An idempotent expiry job sweeps parties where `now - host_disconnected_at > GRACE_PERIOD` (e.g., 5 min) and either ends the party or transfers host ownership via a conditional update (`WHERE status = 'ACTIVE' AND host_id = ?`).
4. If the host reconnects before the grace period expires, clear `host_disconnected_at` and resume normally.

## Assumptions & Limitations

- **Assumptions:**
  - Non-subscribed guests are allowed to watch a party via invite link.
  - Host auto-join is excluded from `joins_total`, `unique_joiners`, and join shares.
  - `X-User-Id` and `X-Subscribed` are trusted headers (dev only).
- **Limitations:**
  - In-memory state is lost on restart; single instance only.
  - Disconnecting without calling `/leave` is not reflected in presence or dwell time (dead SSE emitters are dropped on the 15s `:ping` heartbeat).
  - A guest who later subscribes under a different `userId` is not attributed in `subscription_conversions`.
  - Invites have no expiry, revocation, or participant cap.
  - No real authentication, CDN signing, or full SSE replay buffer (only last 50 chat messages on join).
