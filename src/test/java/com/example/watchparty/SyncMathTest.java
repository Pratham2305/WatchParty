package com.example.watchparty;

import com.example.watchparty.Models.CorrectionAction;
import com.example.watchparty.Models.PlaybackStatus;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for the pure playback-position and drift-correction math. */
class SyncMathTest {

    @Test
    void vodPlayingAdvancesWithElapsedTime() {
        long anchorAtMs = 1_000_000L;
        long nowMs = anchorAtMs + 5_000L;
        long result = SyncMath.expectedVodPositionMs(PlaybackStatus.PLAYING, 10_000L, anchorAtMs, 7_200_000L, nowMs);
        assertThat(result).isEqualTo(15_000L);
    }

    @Test
    void vodPausedStaysAtAnchor() {
        long anchorAtMs = 1_000_000L;
        long nowMs = anchorAtMs + 5_000L;
        long result = SyncMath.expectedVodPositionMs(PlaybackStatus.PAUSED, 10_000L, anchorAtMs, 7_200_000L, nowMs);
        assertThat(result).isEqualTo(10_000L);
    }

    @Test
    void vodPlayingClampsToDuration() {
        long anchorAtMs = 0L;
        long nowMs = 1_000_000L;
        long durationMs = 500_000L;
        long result = SyncMath.expectedVodPositionMs(PlaybackStatus.PLAYING, 0L, anchorAtMs, durationMs, nowMs);
        assertThat(result).isEqualTo(durationMs);
    }

    @Test
    void liveExpectedPositionLagsBehindEdge() {
        long streamStartMs = 1_000_000L;
        long nowMs = streamStartMs + 10_000L;
        long result = SyncMath.expectedLivePositionMs(streamStartMs, nowMs);
        assertThat(result).isEqualTo(5_000L);
    }

    @Test
    void liveExpectedPositionFloorsAtZero() {
        long streamStartMs = 1_000_000L;
        long nowMs = streamStartMs + 1_000L;
        long result = SyncMath.expectedLivePositionMs(streamStartMs, nowMs);
        assertThat(result).isEqualTo(0L);
    }

    @Test
    void correctionIsNoneAtToleranceBoundary() {
        CorrectionAction action = SyncMath.correctionAction(10_750L, 10_000L);
        assertThat(action).isEqualTo(CorrectionAction.NONE);
    }

    @Test
    void correctionIsSeekJustPastToleranceBoundary() {
        CorrectionAction action = SyncMath.correctionAction(10_751L, 10_000L);
        assertThat(action).isEqualTo(CorrectionAction.SEEK);
    }
}
