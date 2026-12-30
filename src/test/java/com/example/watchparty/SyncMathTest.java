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

    @Test
    void lateJoinExpectedPositionDiffersBetweenPlayingAndPaused() {
        long anchorAtMs = 1_000_000L;
        long joinAtMs = anchorAtMs + 12_000L;
        long playingPos = SyncMath.expectedVodPositionMs(PlaybackStatus.PLAYING, 30_000L, anchorAtMs, 100_000L, joinAtMs);
        long pausedPos = SyncMath.expectedVodPositionMs(PlaybackStatus.PAUSED, 30_000L, anchorAtMs, 100_000L, joinAtMs);

        assertThat(playingPos).isEqualTo(42_000L);
        assertThat(pausedPos).isEqualTo(30_000L);
    }

    @Test
    void lateJoinClampsToDurationAndLiveFloorsAtZero() {
        long vodPos = SyncMath.expectedVodPositionMs(PlaybackStatus.PLAYING, 90_000L, 0L, 100_000L, 50_000L);
        long livePos = SyncMath.expectedLivePositionMs(10_000L, 14_999L);

        assertThat(vodPos).isEqualTo(100_000L);
        assertThat(livePos).isEqualTo(0L);
    }
}
