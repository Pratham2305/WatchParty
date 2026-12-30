package com.example.watchparty;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Container for the plain data classes used across the watch party service.
 * Kept as nested types in one file to avoid a separate model package.
 */
public final class Models {

    private Models() {
    }

    /** Streaming mode of a party: pre-recorded video on demand, or a live stream. */
    public enum Mode { VOD, LIVE }

    /** Lifecycle status of a party. */
    public enum PartyStatus { ACTIVE, ENDED }

    /** Playback state: actively playing, or paused (pause is only valid for VOD). */
    public enum PlaybackStatus { PLAYING, PAUSED }

    /** Action a host can request on the shared playback timeline. */
    public enum PlaybackActionType { PLAY, PAUSE, SEEK }

    /** Correction instructed to a client whose reported position has drifted. */
    public enum CorrectionAction { NONE, SEEK }

    /** A title in the mocked catalog that a party can be created around. */
    public static class CatalogItem {
        public String contentId;
        public String title;
        public Mode mode;
        public Long durationMs;
        public Long broadcastStartMs;

        public CatalogItem(String contentId, String title, Mode mode, Long durationMs) {
            this(contentId, title, mode, durationMs, null);
        }

        public CatalogItem(String contentId, String title, Mode mode, Long durationMs, Long broadcastStartMs) {
            this.contentId = contentId;
            this.title = title;
            this.mode = mode;
            this.durationMs = durationMs;
            this.broadcastStartMs = broadcastStartMs;
        }
    }

    /** A watch party: a host-owned room tied to one piece of content. */
    public static class Party {
        public String id;
        public String hostId;
        public String contentId;
        public Mode mode;
        public volatile PartyStatus status;
        public String shareToken;
        public long createdAt;
        public volatile Long endedAt;

        public Party(String id, String hostId, String contentId, Mode mode, String shareToken, long createdAt) {
            this.id = id;
            this.hostId = hostId;
            this.contentId = contentId;
            this.mode = mode;
            this.status = PartyStatus.ACTIVE;
            this.shareToken = shareToken;
            this.createdAt = createdAt;
        }
    }

    /** The shared playback timeline for one party; exactly one instance per party. */
    public static class Playback {
        public PlaybackStatus status;
        public long anchorPositionMs;
        public long anchorAtMs;
        public Long streamStartMs;
        public Long durationMs;
        public long version = 0;
        public boolean started = false;

        public Playback(PlaybackStatus status, long anchorPositionMs, long anchorAtMs, Long streamStartMs, Long durationMs) {
            this.status = status;
            this.anchorPositionMs = anchorPositionMs;
            this.anchorAtMs = anchorAtMs;
            this.streamStartMs = streamStartMs;
            this.durationMs = durationMs;
        }
    }

    /** One user's membership in one party; a user has at most one active session per party. */
    public static class Session {
        public String partyId;
        public String userId;
        public boolean guest;
        public boolean subscribed;
        public long joinedAt;
        public volatile Long leftAt;
        public boolean lateJoin;
        public final Set<String> deviceIds = ConcurrentHashMap.newKeySet();

        public Session(String partyId, String userId, boolean guest, boolean subscribed, long joinedAt, boolean lateJoin) {
            this.partyId = partyId;
            this.userId = userId;
            this.guest = guest;
            this.subscribed = subscribed;
            this.joinedAt = joinedAt;
            this.lateJoin = lateJoin;
        }
    }

    /** A reaction or chat event published to Kafka and fanned out over SSE. */
    public record Interaction(String type, String partyId, String userId, String displayName, String value, long at) {
    }

    /** A subscription purchase event, kept only for conversion-rate metrics. */
    public record Purchase(String userId, String planId, long at) {
    }

    /** Correction instructions sent to a client whose reported position has drifted. */
    public record Correction(CorrectionAction action, Long targetMs) {
    }

    /**
     * Full sync payload returned to a client on join, late join, or on-demand sync.
     * Clients should drop responses whose {@code version} is older than the latest applied version.
     */
    public record SyncPayload(Mode mode, PlaybackStatus status, long expectedPositionMs, long serverTimeMs,
                               String manifestUrl, Correction correction, long version, int deviceCount) {
    }

    /**
     * Snapshot of playback state returned after a host action or pushed over SSE.
     * Clients should drop events whose {@code version} is older than the latest applied version.
     */
    public record PlaybackState(Mode mode, PlaybackStatus status, long anchorPositionMs, long expectedPositionMs,
                                 long serverTimeMs, Long durationMs, Long streamStartMs, long version) {
    }

    /** Response returned when a party is created. */
    public record CreatePartyResponse(String partyId, String shareToken, String shareLink) {
    }

    /** Preview of a party shown before a viewer joins via an invite link. */
    public record InvitePreview(String partyId, Mode mode, String contentId, PartyStatus status, int participantCount) {
    }

    /** Response returned after joining via an invite link. */
    public record JoinResponse(String userId, SyncPayload sync, int deviceCount, List<Interaction> recentChat) {
    }
}
