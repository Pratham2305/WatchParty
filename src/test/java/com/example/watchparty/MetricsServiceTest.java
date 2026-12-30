package com.example.watchparty;

import com.example.watchparty.Models.Session;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for the in-memory KPI computation in {@link MetricsService}. */
class MetricsServiceTest {

    private static final long DAY_MS = 24L * 60 * 60 * 1000;

    @Test
    void averageDwellOnlyCountsClosedSessions() {
        MetricsService metrics = new MetricsService();
        Session closedA = new Session("wp_1", "u1", false, true, 0L, false);
        closedA.leftAt = 10_000L;
        Session closedB = new Session("wp_1", "u2", false, true, 0L, false);
        closedB.leftAt = 30_000L;
        Session stillOpen = new Session("wp_1", "u3", false, true, 0L, false);

        metrics.recordSession(closedA);
        metrics.recordSession(closedB);
        metrics.recordSession(stillOpen);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat((Double) result.get("avg_dwell_seconds")).isEqualTo(20.0);
    }

    @Test
    void conversionCountedWithinSevenDayWindow() {
        MetricsService metrics = new MetricsService();
        long joinedAt = 1_000_000L;
        Session session = new Session("wp_1", "u1", false, false, joinedAt, false);
        metrics.recordSession(session);

        long purchaseAt = joinedAt + 3 * DAY_MS;
        metrics.recordPurchase("u1", "plan-basic", purchaseAt);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("subscription_conversions")).isEqualTo(1L);
    }

    @Test
    void conversionNotCountedOutsideSevenDayWindow() {
        MetricsService metrics = new MetricsService();
        long joinedAt = 1_000_000L;
        Session session = new Session("wp_1", "u1", false, false, joinedAt, false);
        metrics.recordSession(session);

        long purchaseAt = joinedAt + 8 * DAY_MS;
        metrics.recordPurchase("u1", "plan-basic", purchaseAt);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("subscription_conversions")).isEqualTo(0L);
    }

    @Test
    void interactionRateIsInteractingOverUniqueJoiners() {
        MetricsService metrics = new MetricsService();
        metrics.recordSession(new Session("wp_1", "u1", false, true, 0L, false));
        metrics.recordSession(new Session("wp_1", "u2", false, true, 0L, false));
        metrics.recordInteraction("wp_1", "u1", "reaction");

        Map<String, Object> result = metrics.computeMetrics();
        assertThat((Double) result.get("interaction_rate")).isEqualTo(0.5);
        assertThat(result.get("reactions_total")).isEqualTo(1L);
    }

    @Test
    void purchasesAreDedupedByUserAndPlan() {
        MetricsService metrics = new MetricsService();
        Session session = new Session("wp_1", "u1", false, false, 0L, false);
        metrics.recordSession(session);

        metrics.recordPurchase("u1", "plan-basic", 10_000L);
        metrics.recordPurchase("u1", "plan-basic", 20_000L);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("subscription_conversions")).isEqualTo(1L);
    }

    @Test
    void conversionRateIsZeroWhenNoNonSubscribedJoiners() {
        MetricsService metrics = new MetricsService();
        metrics.recordSession(new Session("wp_1", "sub1", false, true, 0L, false));
        metrics.recordPurchase("sub1", "plan-pro", 10_000L);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("subscription_conversions")).isEqualTo(0L);
        assertThat((Double) result.get("conversion_rate")).isEqualTo(0.0);
    }

    @Test
    void conversionRateOnlyCountsNonSubscribedJoinersInNumerator() {
        MetricsService metrics = new MetricsService();
        metrics.recordSession(new Session("wp_1", "alreadySub", false, true, 0L, false));
        metrics.recordSession(new Session("wp_1", "guest1", true, false, 0L, false));
        metrics.recordSession(new Session("wp_1", "viewer2", false, false, 0L, false));

        metrics.recordPurchase("alreadySub", "plan-pro", 5_000L);
        metrics.recordPurchase("guest1", "plan-basic", 10_000L);

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("subscription_conversions")).isEqualTo(1L);
        assertThat((Double) result.get("conversion_rate")).isEqualTo(0.5);
    }

    @Test
    void interactionRateExcludesHostWhoIsNotInJoinSessions() {
        MetricsService metrics = new MetricsService();
        metrics.recordSession(new Session("wp_1", "viewerA", false, false, 0L, false));
        metrics.recordSession(new Session("wp_1", "guest1", true, false, 0L, false));
        // Host is not recorded as a join session.
        metrics.recordInteraction("wp_1", "host1", "reaction");
        metrics.recordInteraction("wp_1", "viewerA", "chat");

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("interacting_users")).isEqualTo(1L);
        assertThat((Double) result.get("interaction_rate")).isEqualTo(0.5);
        assertThat(result.get("reactions_total")).isEqualTo(1L);
        assertThat(result.get("chat_total")).isEqualTo(1L);
    }

    @Test
    void interactionInOnePartyDoesNotCountAsInteractingInAnotherParty() {
        MetricsService metrics = new MetricsService();
        // User joined wp_2 silently, but only interacted in wp_1 (where they were host).
        metrics.recordSession(new Session("wp_2", "hostA", false, true, 0L, false));
        metrics.recordInteraction("wp_1", "hostA", "chat");

        Map<String, Object> result = metrics.computeMetrics();
        assertThat(result.get("interacting_users")).isEqualTo(0L);
        assertThat((Double) result.get("interaction_rate")).isEqualTo(0.0);
        assertThat(result.get("chat_total")).isEqualTo(1L);
    }
}
