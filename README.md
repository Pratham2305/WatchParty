# Watch Party

A small Spring Boot backend for a "watch together" feature: create a party around a piece
of content, invite people to join, keep playback in sync, and send reactions/chat in real
time over Server-Sent Events. Everything is in-memory — there is no database.

## What is mocked

- **Catalog** — a hardcoded list of 2 VOD titles and 1 LIVE title (`WatchPartyService.CATALOG`).
- **CDN** — `manifestUrl` is a templated string (`https://cdn.example.test/{contentId}/master.m3u8`), not a real stream.
- **Auth** — identity is trusted request headers (`X-User-Id`, `X-Subscribed`), no tokens or sessions.
- **Purchases** — `POST /webhooks/subscription-purchased` is a stand-in for a real billing webhook.

## Quick start

```bash
docker compose up -d        # starts a single-broker Kafka (KRaft mode) on localhost:9092
./mvnw spring-boot:run       # starts the app on localhost:8080
./demo/demo.sh                # runs the end-to-end demo (requires curl + jq)
```

Run tests with:

```bash
./mvnw test
```

## Identity model (dev only)

- `X-User-Id`: required for every call except joining an invite.
- `X-Subscribed: true|false`: trusted as-is; only subscribers can create parties.
- Joining an invite without `X-User-Id` creates a guest with id `guest-<8 chars>`; the
  guest must send that id as `X-User-Id` on subsequent calls.
- `X-Device-Id` is accepted but ignored; a second device joining with the same
  `X-User-Id` returns the existing session (one session per user per party).

## Endpoints

| Method | Path | Who | Notes |
|---|---|---|---|
| GET | `/api/v1/catalog/search?q=` | any | Filters the mock catalog |
| POST | `/api/v1/parties` | subscriber | `{contentId, mode}`; host auto-joins |
| POST | `/api/v1/parties/{id}/playback` | host | `{action, positionMs?}`; 400 on LIVE pause/seek, 409 if ended |
| GET | `/api/v1/parties/{id}/sync?clientPositionMs=` | participant | Current/expected position + drift correction |
| POST | `/api/v1/parties/{id}/end` | host | Ends the party, closes sessions, emits `party.ended` |
| GET | `/api/v1/invites/{token}` | any | Invite preview; counts as a link preview |
| POST | `/api/v1/invites/{token}/join` | any | `{displayName}`; idempotent per user |
| POST | `/api/v1/parties/{id}/leave` | participant | Marks the session as left |
| POST | `/api/v1/parties/{id}/reactions` | participant | `{emoji}`; 503 if Kafka is unreachable |
| POST | `/api/v1/parties/{id}/chat` | participant | `{text}`, max 280 chars; 503 if Kafka is unreachable |
| GET | `/api/v1/parties/{id}/events` | participant | SSE stream |
| POST | `/api/v1/webhooks/subscription-purchased` | any (demo) | `{userId, planId}`; deduplicated |
| GET | `/api/v1/metrics` | any | KPIs |

## Assumptions and limitations

- In-memory storage: all state is lost on restart; single instance only (no shared state
  across replicas, no sticky-session requirement handled).
- `X-Subscribed` and `X-User-Id` are trusted as-is — there is no real authentication.
- A party's `mode` in `POST /parties` must match the mode of the looked-up catalog entry,
  or the request is rejected with 400.
- `displayName` from an invite join is stored only in memory per `(partyId, userId)` and
  used as the `displayName` on reaction/chat events; the host's own display name is its
  `userId` (hosts don't submit a display name).
- SSE has no replay buffer and no heartbeat; on reconnect, a client is expected to call
  `/sync` again to catch up.
- Kafka is used only for reactions and chat — playback and presence events are broadcast
  directly over SSE without going through Kafka.
- `spring.kafka.producer.properties.max.block.ms` is set to 3000 in `application.yml`.
  Without it, `KafkaProducer.send()` itself can block for up to 60s (the Kafka client
  default) when the broker is unreachable, before `InteractionService`'s own
  `.get(3, SECONDS)` timeout even starts — so the 503 path would be slow instead of
  fast. This keeps "Kafka unreachable" failures fast and predictable.
