package com.example.watchparty;

import com.example.watchparty.Models.CorrectionAction;
import com.example.watchparty.Models.PlaybackStatus;

/**
 * Pure, stateless functions that compute expected playback position and client drift
 * correction. No I/O, no server state - everything needed is passed as an argument.
 */
public final class SyncMath {

    public static final long DRIFT_TOLERANCE_MS = 750;
    public static final long LIVE_EDGE_LAG_MS = 5000;

    private SyncMath() {
    }

    /** Expected VOD position: anchor plus elapsed time while playing, clamped to duration; frozen while paused. */
    public static long expectedVodPositionMs(PlaybackStatus status, long anchorPositionMs, long anchorAtMs,
                                              long durationMs, long nowMs) {
        if (status == PlaybackStatus.PAUSED) {
            return anchorPositionMs;
        }
        long elapsed = anchorPositionMs + (nowMs - anchorAtMs);
        return Math.min(elapsed, durationMs);
    }

    /** Expected LIVE position: wall-clock time since stream start, minus a fixed edge lag, floored at 0. */
    public static long expectedLivePositionMs(long streamStartMs, long nowMs) {
        return Math.max(0, nowMs - streamStartMs - LIVE_EDGE_LAG_MS);
    }

    /** NONE if the client's reported position is within tolerance of expected, otherwise SEEK. */
    public static CorrectionAction correctionAction(long clientPositionMs, long expectedPositionMs) {
        long drift = clientPositionMs - expectedPositionMs;
        return Math.abs(drift) <= DRIFT_TOLERANCE_MS ? CorrectionAction.NONE : CorrectionAction.SEEK;
    }
}
