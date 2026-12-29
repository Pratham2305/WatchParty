# Design

## Components

```mermaid
flowchart LR
    Client -->|REST| Controller[WatchPartyController]
    Controller --> Service[WatchPartyService]
    Controller --> Interaction[InteractionService]
    Controller --> Metrics[MetricsService]
    Service --> Sse[SseRegistry]
    Interaction -->|produce| Kafka[(wp.interactions)]
    Kafka -->|consume| Listener[InteractionListener]
    Listener --> Metrics
    Listener --> Sse
    Sse -->|SSE stream| Client
```

## Flows

1. **Create and play.** Subscriber calls `POST /parties` → `WatchPartyService` creates a `Party` and `Playback` (anchored at position 0, paused), auto-joins the host as a `Session`. Host calls `POST /parties/{id}/playback` with `PLAY` → anchor is set to `now`, and for LIVE the `streamStartMs` clock starts. The new state is broadcast over SSE.
2. **Late join.** A viewer calls `POST /invites/{token}/join`. The service resolves (or creates) a `Session`, computes the expected position via `SyncMath` at join time, and marks `isLateJoin = expectedPositionMs > 0`. The join response already carries a full `sync` payload so the client can seek immediately.
3. **Reactions and chat via Kafka to SSE.** `POST /parties/{id}/reactions|chat` is validated by `InteractionService` (participant check, emoji allow-list / text length) then published to `wp.interactions` keyed by `partyId`, waiting up to 3s for the broker ack (503 on failure/timeout). `InteractionListener` consumes the topic, records the event in `MetricsService`, and re-publishes it to every SSE subscriber of that party via `SseRegistry`.
4. **Metrics and conversion.** Every session, preview, interaction, and purchase is recorded by reference into `MetricsService` as it happens. `GET /metrics` computes all KPIs on demand from that in-memory state, including `subscription_conversions`: a purchase counts if the same user had a session that started no more than 7 days before the purchase.

## Key decisions

- **Host is the only writer** of the playback timeline — avoids conflict resolution between multiple controllers.
- **Server time is the source of truth** (`System.currentTimeMillis()`) — clients always reconcile to the server's anchor, never the other way around.
- **Kafka only for interactions** — reactions/chat are the only events that benefit from a durable, fan-out log; playback and presence are broadcast directly over SSE.
- **One session per user per party** — matches the multi-device requirement cleanly: a second device is just a second subscriber to the same session state.
- **In-memory storage** — fastest path to a working demo; this is explicitly not meant to survive a restart or scale beyond one instance.

## Not built yet / next steps

- Persistence (every party/session/metric is lost on restart).
- Redis (or similar) for shared playback state across multiple app instances.
- SSE heartbeats to detect dead connections proactively.
- Host-offline handling (no watchdog if the host disconnects mid-party).
- Rate limiting on reactions/chat/joins.
- Per-instance Kafka consumer groups for horizontal scaling of the listener.
- Real authentication (today: trusted `X-User-Id` / `X-Subscribed` headers).
- Real CDN integration (today: a mock `manifestUrl` template).
