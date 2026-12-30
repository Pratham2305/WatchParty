package com.example.watchparty;

import com.example.watchparty.Models.Purchase;
import com.example.watchparty.Models.Session;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Records business events in memory and computes the KPIs exposed at GET /metrics.
 * Sessions are stored by reference so that later mutation (e.g. leftAt) is reflected automatically.
 */
@Service
public class MetricsService {

    private static final long SEVEN_DAYS_MS = 7L * 24 * 60 * 60 * 1000;

    private final AtomicLong partiesCreated = new AtomicLong();
    private final AtomicLong previews = new AtomicLong();
    private final AtomicLong reactionsTotal = new AtomicLong();
    private final AtomicLong chatTotal = new AtomicLong();

    private final List<Session> sessions = new CopyOnWriteArrayList<>();
    private final Set<String> interactingByPartyAndUser = ConcurrentHashMap.newKeySet();
    private final List<Purchase> purchases = new CopyOnWriteArrayList<>();
    private final Set<String> purchaseDedupeKeys = ConcurrentHashMap.newKeySet();

    public void recordPartyCreated() {
        partiesCreated.incrementAndGet();
    }

    public void recordPreview() {
        previews.incrementAndGet();
    }

    public void recordSession(Session session) {
        sessions.add(session);
    }

    public void recordInteraction(String partyId, String userId, String type) {
        interactingByPartyAndUser.add(partyId + ":" + userId);
        if ("reaction".equals(type)) {
            reactionsTotal.incrementAndGet();
        } else if ("chat".equals(type)) {
            chatTotal.incrementAndGet();
        }
    }

    public void recordPurchase(String userId, String planId, long at) {
        if (purchaseDedupeKeys.add(userId + "|" + planId)) {
            purchases.add(new Purchase(userId, planId, at));
        }
    }

    public Map<String, Object> computeMetrics() {
        List<Session> snapshot = List.copyOf(sessions);
        long joinsTotal = snapshot.size();
        long uniqueJoiners = snapshot.stream().map(s -> s.userId).distinct().count();
        long lateJoins = snapshot.stream().filter(s -> s.lateJoin).count();
        long guestJoins = snapshot.stream().filter(s -> s.guest).count();

        List<Session> closed = snapshot.stream().filter(s -> s.leftAt != null).toList();
        double avgDwellSeconds = closed.isEmpty() ? 0.0
                : closed.stream().mapToLong(s -> s.leftAt - s.joinedAt).average().orElse(0.0) / 1000.0;

        long interactingUserCount = snapshot.stream()
                .filter(s -> interactingByPartyAndUser.contains(s.partyId + ":" + s.userId))
                .map(s -> s.userId)
                .distinct()
                .count();

        long nonSubscribedJoiners = snapshot.stream().filter(s -> !s.subscribed).map(s -> s.userId).distinct().count();

        Set<String> convertedUsers = ConcurrentHashMap.newKeySet();
        for (Purchase purchase : purchases) {
            // Only count non-subscribed joiners so conversion_rate can never exceed 1.0.
            boolean qualifies = snapshot.stream().anyMatch(s ->
                    !s.subscribed
                            && s.userId.equals(purchase.userId())
                            && s.joinedAt <= purchase.at()
                            && (purchase.at() - s.joinedAt) <= SEVEN_DAYS_MS);
            if (qualifies) {
                convertedUsers.add(purchase.userId());
            }
        }
        long subscriptionConversions = convertedUsers.size();

        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("parties_created", partiesCreated.get());
        metrics.put("link_previews", previews.get());
        metrics.put("joins_total", joinsTotal);
        metrics.put("unique_joiners", uniqueJoiners);
        metrics.put("late_join_share", ratio(lateJoins, joinsTotal));
        metrics.put("guest_join_share", ratio(guestJoins, joinsTotal));
        metrics.put("avg_dwell_seconds", avgDwellSeconds);
        metrics.put("interacting_users", interactingUserCount);
        metrics.put("interaction_rate", ratio(interactingUserCount, uniqueJoiners));
        metrics.put("reactions_total", reactionsTotal.get());
        metrics.put("chat_total", chatTotal.get());
        metrics.put("subscription_conversions", subscriptionConversions);
        metrics.put("conversion_rate", ratio(subscriptionConversions, nonSubscribedJoiners));
        return metrics;
    }

    private double ratio(long numerator, long denominator) {
        return denominator == 0 ? 0.0 : (double) numerator / denominator;
    }
}
