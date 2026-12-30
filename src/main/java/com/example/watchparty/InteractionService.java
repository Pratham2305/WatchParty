package com.example.watchparty;

import com.example.watchparty.Models.Interaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Validates reactions and chat messages, enforces a per-user sliding-window rate limit,
 * then publishes them to Kafka for {@link InteractionListener} to fan out.
 */
@Service
public class InteractionService {

    private static final Logger log = LoggerFactory.getLogger(InteractionService.class);
    private static final String TOPIC = "wp.interactions";
    private static final Set<String> ALLOWED_EMOJI = Set.of("\uD83D\uDC4D", "\u2764\uFE0F", "\uD83D\uDE02",
            "\uD83D\uDE2E", "\uD83D\uDE22", "\uD83D\uDD25");
    private static final int MAX_CHAT_LENGTH = 280;
    private static final int RATE_LIMIT_MAX = 5;
    private static final long RATE_LIMIT_WINDOW_MS = 5_000L;

    private final WatchPartyService watchPartyService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Map<String, Deque<Long>> interactionTimestamps = new ConcurrentHashMap<>();

    public InteractionService(WatchPartyService watchPartyService, KafkaTemplate<String, String> kafkaTemplate,
                               ObjectMapper objectMapper) {
        this.watchPartyService = watchPartyService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void sendReaction(String partyId, String userId, String emoji) {
        watchPartyService.requireParticipant(partyId, userId);
        if (emoji == null || !ALLOWED_EMOJI.contains(emoji)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unsupported emoji");
        }
        checkRateLimit(partyId, userId);
        publish("reaction", partyId, userId, emoji);
    }

    public void sendChat(String partyId, String userId, String text) {
        watchPartyService.requireParticipant(partyId, userId);
        String trimmed = text == null ? "" : text.trim();
        if (trimmed.isEmpty() || trimmed.length() > MAX_CHAT_LENGTH) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Chat text must be 1-280 characters");
        }
        checkRateLimit(partyId, userId);
        publish("chat", partyId, userId, trimmed);
    }

    private void checkRateLimit(String partyId, String userId) {
        long now = System.currentTimeMillis();
        String key = partyId + ":" + userId;
        Deque<Long> window = interactionTimestamps.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (window) {
            while (!window.isEmpty() && (now - window.peekFirst()) >= RATE_LIMIT_WINDOW_MS) {
                window.removeFirst();
            }
            if (window.size() >= RATE_LIMIT_MAX) {
                throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Rate limit exceeded");
            }
            window.addLast(now);
        }
    }

    private void publish(String type, String partyId, String userId, String value) {
        String displayName = watchPartyService.displayNameFor(partyId, userId);
        Interaction interaction = new Interaction(type, partyId, userId, displayName, value, System.currentTimeMillis());
        try {
            String json = objectMapper.writeValueAsString(interaction);
            kafkaTemplate.send(TOPIC, partyId, json).get(3, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("Failed to publish {} event for party {}", type, partyId, e);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka unreachable");
        }
    }
}
