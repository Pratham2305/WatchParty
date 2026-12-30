package com.example.watchparty;

import com.example.watchparty.Models.Interaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes reaction and chat events from Kafka, records them for metrics and recent chat
 * history, and broadcasts them to SSE subscribers of the originating party.
 */
@Component
public class InteractionListener {

    private final ObjectMapper objectMapper;
    private final WatchPartyService watchPartyService;
    private final MetricsService metricsService;
    private final SseRegistry sseRegistry;

    public InteractionListener(ObjectMapper objectMapper, WatchPartyService watchPartyService,
                               MetricsService metricsService, SseRegistry sseRegistry) {
        this.objectMapper = objectMapper;
        this.watchPartyService = watchPartyService;
        this.metricsService = metricsService;
        this.sseRegistry = sseRegistry;
    }

    @KafkaListener(topics = "wp.interactions", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(String json) throws Exception {
        Interaction interaction = objectMapper.readValue(json, Interaction.class);
        metricsService.recordInteraction(interaction.partyId(), interaction.userId(), interaction.type());
        if ("chat".equals(interaction.type())) {
            watchPartyService.recordRecentChat(interaction);
        }
        sseRegistry.broadcast(interaction.partyId(), interaction.type(), json);
    }
}
