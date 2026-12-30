package com.example.watchparty;

import com.example.watchparty.Models.CatalogItem;
import com.example.watchparty.Models.Correction;
import com.example.watchparty.Models.CorrectionAction;
import com.example.watchparty.Models.CreatePartyResponse;
import com.example.watchparty.Models.Interaction;
import com.example.watchparty.Models.InvitePreview;
import com.example.watchparty.Models.JoinResponse;
import com.example.watchparty.Models.Mode;
import com.example.watchparty.Models.Party;
import com.example.watchparty.Models.PartyStatus;
import com.example.watchparty.Models.Playback;
import com.example.watchparty.Models.PlaybackActionType;
import com.example.watchparty.Models.PlaybackState;
import com.example.watchparty.Models.PlaybackStatus;
import com.example.watchparty.Models.Session;
import com.example.watchparty.Models.SyncPayload;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Owns all party, playback, and session state and the rules around them.
 * Everything lives in memory; there is no persistence layer.
 */
@Service
public class WatchPartyService {

    private static final String ALPHANUMERIC = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int MAX_RECENT_CHAT = 50;
    // Simulates a live broadcast that started 60s before server startup so /sync is positive before host PLAY.
    private static final long LIVE_BROADCAST_START_MS = System.currentTimeMillis() - 60_000L;

    private static final List<CatalogItem> CATALOG = List.of(
            new CatalogItem("mv-001", "The Great Heist", Mode.VOD, 7_200_000L),
            new CatalogItem("mv-002", "Garden of Time", Mode.VOD, 5_400_000L),
            new CatalogItem("live-001", "Studio 42 Live", Mode.LIVE, null, LIVE_BROADCAST_START_MS)
    );

    private final Map<String, Party> partiesById = new ConcurrentHashMap<>();
    private final Map<String, String> partyIdByShareToken = new ConcurrentHashMap<>();
    private final Map<String, Playback> playbackByPartyId = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Session>> sessionsByParty = new ConcurrentHashMap<>();
    private final Map<String, String> displayNamesByPartyAndUser = new ConcurrentHashMap<>();
    private final Map<String, Deque<Interaction>> recentChatByParty = new ConcurrentHashMap<>();

    private final SseRegistry sseRegistry;
    private final MetricsService metricsService;
    private final ObjectMapper objectMapper;

    public WatchPartyService(SseRegistry sseRegistry, MetricsService metricsService, ObjectMapper objectMapper) {
        this.sseRegistry = sseRegistry;
        this.metricsService = metricsService;
        this.objectMapper = objectMapper;
    }

    public List<CatalogItem> searchCatalog(String q) {
        if (q == null || q.isBlank()) {
            return CATALOG;
        }
        String needle = q.toLowerCase();
        return CATALOG.stream().filter(c -> c.title.toLowerCase().contains(needle)).toList();
    }

    public CreatePartyResponse createParty(String hostId, boolean subscribed, String contentId, Mode mode, String deviceId) {
        if (!subscribed) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Only subscribers can create parties");
        }
        CatalogItem catalogItem = CATALOG.stream().filter(c -> c.contentId.equals(contentId)).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown contentId"));
        if (mode != catalogItem.mode) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "mode does not match catalog entry");
        }

        long now = System.currentTimeMillis();
        String id = "wp_" + randomString(8);
        String token = randomString(22);
        Party party = new Party(id, hostId, contentId, mode, token, now);
        partiesById.put(id, party);
        partyIdByShareToken.put(token, id);

        Long durationMs = mode == Mode.VOD ? catalogItem.durationMs : null;
        Long streamStartMs = mode == Mode.LIVE ? catalogItem.broadcastStartMs : null;
        playbackByPartyId.put(id, new Playback(PlaybackStatus.PAUSED, 0, now, streamStartMs, durationMs));

        Session hostSession = new Session(id, hostId, false, true, now, false);
        hostSession.deviceIds.add(normalizeDeviceId(deviceId));
        sessionsByParty.computeIfAbsent(id, k -> new ConcurrentHashMap<>()).put(hostId, hostSession);
        displayNamesByPartyAndUser.put(id + ":" + hostId, hostId);
        // Host is excluded from joins_total, unique_joiners, and join shares.
        metricsService.recordPartyCreated();

        String shareLink = "https://watchparty.example.test/invite/" + token;
        return new CreatePartyResponse(id, token, shareLink);
    }

    public PlaybackState applyPlayback(String partyId, String userId, PlaybackActionType action, Long positionMs) {
        Party party = getPartyOrThrow(partyId);
        PlaybackState state;
        synchronized (party) {
            requireActive(party);
            requireHost(party, userId);
            requireActiveParticipant(partyId, userId);

            if (action == null) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "action is required");
            }
            if (party.mode == Mode.LIVE && (action == PlaybackActionType.PAUSE || action == PlaybackActionType.SEEK)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "LIVE parties cannot be paused or seeked");
            }

            Playback playback = playbackByPartyId.get(partyId);
            synchronized (playback) {
                long now = System.currentTimeMillis();
                if (party.mode == Mode.LIVE) {
                    if (action == PlaybackActionType.PLAY) {
                        if (playback.streamStartMs == null) {
                            playback.streamStartMs = now;
                        }
                        playback.status = PlaybackStatus.PLAYING;
                        playback.started = true;
                    }
                } else {
                    switch (action) {
                        case PLAY -> {
                            long pos;
                            if (positionMs != null) {
                                validateVodPosition(positionMs, playback.durationMs);
                                pos = positionMs;
                            } else if (playback.status == PlaybackStatus.PAUSED) {
                                pos = playback.anchorPositionMs;
                            } else {
                                pos = SyncMath.expectedVodPositionMs(playback.status, playback.anchorPositionMs,
                                        playback.anchorAtMs, playback.durationMs, now);
                            }
                            playback.anchorPositionMs = pos;
                            playback.anchorAtMs = now;
                            playback.status = PlaybackStatus.PLAYING;
                            playback.started = true;
                        }
                        case PAUSE -> {
                            long expected = SyncMath.expectedVodPositionMs(playback.status, playback.anchorPositionMs,
                                    playback.anchorAtMs, playback.durationMs, now);
                            playback.anchorPositionMs = expected;
                            playback.anchorAtMs = now;
                            playback.status = PlaybackStatus.PAUSED;
                        }
                        case SEEK -> {
                            if (positionMs == null) {
                                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "positionMs is required for SEEK");
                            }
                            validateVodPosition(positionMs, playback.durationMs);
                            playback.anchorPositionMs = positionMs;
                            playback.anchorAtMs = now;
                        }
                    }
                }
                playback.version++;
                state = currentPlaybackState(party, playback, now);
            }
        }
        broadcastJson(partyId, "playback", state);
        return state;
    }

    public SyncPayload sync(String partyId, String userId, Long clientPositionMs) {
        Party party = getPartyOrThrow(partyId);
        synchronized (party) {
            Session session = requireActiveParticipant(partyId, userId);
            Playback playback = playbackByPartyId.get(partyId);
            synchronized (playback) {
                return buildSyncPayload(party, playback, session, clientPositionMs);
            }
        }
    }

    public void endParty(String partyId, String userId) {
        Party party = getPartyOrThrow(partyId);
        long endedAt;
        synchronized (party) {
            requireHost(party, userId);
            if (party.status == PartyStatus.ENDED) {
                return;
            }
            endedAt = System.currentTimeMillis();
            party.status = PartyStatus.ENDED;
            party.endedAt = endedAt;
            Map<String, Session> sessions = sessionsByParty.getOrDefault(partyId, Map.of());
            for (Session session : sessions.values()) {
                session.deviceIds.clear();
                if (session.leftAt == null) {
                    session.leftAt = endedAt;
                }
            }
        }
        broadcastJson(partyId, "party.ended", Map.of("partyId", partyId, "endedAt", endedAt));
        sseRegistry.completeParty(partyId);
    }

    public InvitePreview previewInvite(String token) {
        Party party = getPartyByToken(token);
        synchronized (party) {
            if (party.status == PartyStatus.ENDED) {
                throw new ResponseStatusException(HttpStatus.GONE, "Party has ended");
            }
            metricsService.recordPreview();
            int participantCount = (int) activeSessions(party.id).count();
            return new InvitePreview(party.id, party.mode, party.contentId, party.status, participantCount);
        }
    }

    public JoinResponse joinInvite(String token, String rawUserId, boolean subscribed, String displayName, String deviceId) {
        Party party = getPartyByToken(token);
        boolean emitJoined = false;
        String userId;
        JoinResponse response;
        synchronized (party) {
            if (party.status == PartyStatus.ENDED) {
                throw new ResponseStatusException(HttpStatus.GONE, "Party has ended");
            }

            boolean missingHeader = rawUserId == null || rawUserId.isBlank();
            userId = missingHeader ? "guest-" + randomString(8) : rawUserId;
            String normalizedDevice = normalizeDeviceId(deviceId);

            Map<String, Session> sessions = sessionsByParty.computeIfAbsent(party.id, k -> new ConcurrentHashMap<>());
            Session existing = sessions.get(userId);
            Playback playback = playbackByPartyId.get(party.id);
            Session activeSession;

            if (existing != null && existing.leftAt == null) {
                existing.deviceIds.add(normalizedDevice);
                activeSession = existing;
            } else {
                long now = System.currentTimeMillis();
                boolean lateJoin;
                synchronized (playback) {
                    lateJoin = playback.started && expectedPosition(party, playback, now) > 0;
                }
                Session session = new Session(party.id, userId, missingHeader, subscribed, now, lateJoin);
                session.deviceIds.add(normalizedDevice);
                sessions.put(userId, session);
                if (displayName != null && !displayName.isBlank()) {
                    displayNamesByPartyAndUser.put(party.id + ":" + userId, displayName);
                } else {
                    displayNamesByPartyAndUser.putIfAbsent(party.id + ":" + userId, userId);
                }
                if (!userId.equals(party.hostId)) {
                    metricsService.recordSession(session);
                }
                activeSession = session;
                emitJoined = true;
            }

            SyncPayload sync;
            synchronized (playback) {
                sync = buildSyncPayload(party, playback, activeSession, null);
            }
            response = new JoinResponse(userId, sync, activeSession.deviceIds.size(), recentChat(party.id));
        }
        if (emitJoined) {
            broadcastJson(party.id, "presence", Map.of("userId", userId, "partyId", party.id, "event", "joined"));
        }
        return response;
    }

    public void leave(String partyId, String userId, String deviceId) {
        Party party = getPartyOrThrow(partyId);
        boolean fullyLeft = false;
        synchronized (party) {
            Session session = requireActiveParticipant(partyId, userId);
            if (deviceId == null || deviceId.isBlank()) {
                // Missing X-Device-Id ends the whole session immediately.
                session.deviceIds.clear();
                session.leftAt = System.currentTimeMillis();
                fullyLeft = true;
            } else {
                session.deviceIds.remove(deviceId.trim());
                if (session.deviceIds.isEmpty()) {
                    session.leftAt = System.currentTimeMillis();
                    fullyLeft = true;
                }
            }
        }
        if (fullyLeft) {
            broadcastJson(partyId, "presence", Map.of("userId", userId, "partyId", partyId, "event", "left"));
            sseRegistry.completeUser(partyId, userId);
        }
    }

    public SseEmitter subscribeToEvents(String partyId, String userId) {
        Party party = getPartyOrThrow(partyId);
        SseEmitter emitter;
        PlaybackState state;
        synchronized (party) {
            requireActiveParticipant(partyId, userId);
            Playback playback = playbackByPartyId.get(partyId);
            synchronized (playback) {
                state = currentPlaybackState(party, playback, System.currentTimeMillis());
            }
            emitter = sseRegistry.subscribe(partyId, userId);
        }
        sseRegistry.sendTo(emitter, "playback", toJson(state));
        return emitter;
    }

    public Party getPartyOrThrow(String partyId) {
        Party party = partiesById.get(partyId);
        if (party == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Party not found");
        }
        return party;
    }

    public Session requireParticipant(String partyId, String userId) {
        Party party = getPartyOrThrow(partyId);
        synchronized (party) {
            return requireActiveParticipant(partyId, userId);
        }
    }

    public String displayNameFor(String partyId, String userId) {
        return displayNamesByPartyAndUser.getOrDefault(partyId + ":" + userId, userId);
    }

    /** Keeps up to the last 50 chat messages per party for late joiners. */
    public void recordRecentChat(Interaction chat) {
        Deque<Interaction> deque = recentChatByParty.computeIfAbsent(chat.partyId(), k -> new ArrayDeque<>());
        synchronized (deque) {
            if (deque.size() >= MAX_RECENT_CHAT) {
                deque.removeFirst();
            }
            deque.addLast(chat);
        }
    }

    private List<Interaction> recentChat(String partyId) {
        Deque<Interaction> deque = recentChatByParty.get(partyId);
        if (deque == null) {
            return List.of();
        }
        synchronized (deque) {
            return List.copyOf(deque);
        }
    }

    private Session requireActiveParticipant(String partyId, String userId) {
        if (userId == null || userId.isBlank()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "X-User-Id is required");
        }
        Map<String, Session> sessions = sessionsByParty.get(partyId);
        Session session = sessions == null ? null : sessions.get(userId);
        if (session == null || session.leftAt != null) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Not an active participant");
        }
        return session;
    }

    private void validateVodPosition(long positionMs, Long durationMs) {
        if (positionMs < 0 || (durationMs != null && positionMs > durationMs)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "positionMs out of bounds");
        }
    }

    private static String normalizeDeviceId(String deviceId) {
        return (deviceId == null || deviceId.isBlank()) ? "default" : deviceId.trim();
    }

    private Party getPartyByToken(String token) {
        String partyId = partyIdByShareToken.get(token);
        if (partyId == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Invite not found");
        }
        return getPartyOrThrow(partyId);
    }

    private void requireHost(Party party, String userId) {
        if (userId == null || !userId.equals(party.hostId)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Only the host can do this");
        }
    }

    private void requireActive(Party party) {
        if (party.status == PartyStatus.ENDED) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Party has ended");
        }
    }

    private java.util.stream.Stream<Session> activeSessions(String partyId) {
        return sessionsByParty.getOrDefault(partyId, Map.of()).values().stream().filter(s -> s.leftAt == null);
    }

    private long expectedPosition(Party party, Playback playback, long now) {
        if (party.mode == Mode.LIVE) {
            long streamStart = playback.streamStartMs != null ? playback.streamStartMs : now;
            return SyncMath.expectedLivePositionMs(streamStart, now);
        }
        return SyncMath.expectedVodPositionMs(playback.status, playback.anchorPositionMs, playback.anchorAtMs,
                playback.durationMs, now);
    }

    private SyncPayload buildSyncPayload(Party party, Playback playback, Session session, Long clientPositionMs) {
        long now = System.currentTimeMillis();
        long expected = expectedPosition(party, playback, now);
        String manifestUrl = "https://cdn.example.test/" + party.contentId + "/master.m3u8";
        Correction correction = null;
        if (clientPositionMs != null) {
            CorrectionAction action = SyncMath.correctionAction(clientPositionMs, expected);
            correction = new Correction(action, action == CorrectionAction.SEEK ? expected : null);
        }
        return new SyncPayload(party.mode, playback.status, expected, now, manifestUrl, correction,
                playback.version, session.deviceIds.size());
    }

    private PlaybackState currentPlaybackState(Party party, Playback playback, long now) {
        long expected = expectedPosition(party, playback, now);
        return new PlaybackState(party.mode, playback.status, playback.anchorPositionMs, expected, now,
                playback.durationMs, playback.streamStartMs, playback.version);
    }

    private void broadcastJson(String partyId, String eventName, Object payload) {
        sseRegistry.broadcast(partyId, eventName, toJson(payload));
    }

    private String toJson(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static String randomString(int length) {
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(ALPHANUMERIC.charAt(RANDOM.nextInt(ALPHANUMERIC.length())));
        }
        return sb.toString();
    }
}
