package com.example.watchparty;

import com.example.watchparty.Models.Interaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes reaction and chat events from Kafka, records them for metrics,
 * and broadcasts them to SSE subscribers of the originating party.
 */
@Component
public class InteractionListener {

    private final ObjectMapper objectMapper;
    private final MetricsService metricsService;
    private final SseRegistry sseRegistry;

    public InteractionListener(ObjectMapper objectMapper, MetricsService metricsService, SseRegistry sseRegistry) {
        this.objectMapper = objectMapper;
        this.metricsService = metricsService;
        this.sseRegistry = sseRegistry;
    }

    @KafkaListener(topics = "wp.interactions", groupId = "watchparty")
    public void onMessage(String json) throws Exception {
        Interaction interaction = objectMapper.readValue(json, Interaction.class);
        metricsService.recordInteraction(interaction.userId(), interaction.type());
        sseRegistry.broadcast(interaction.partyId(), interaction.type(), json);
    }
}
