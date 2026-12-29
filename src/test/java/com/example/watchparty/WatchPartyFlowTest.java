package com.example.watchparty;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** End-to-end flow coverage over the full Spring context, with Kafka mocked out. */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.operation-timeout=1",
        "spring.kafka.admin.fail-fast=false",
        "spring.kafka.admin.properties.request.timeout.ms=1000",
        "spring.kafka.admin.properties.default.api.timeout.ms=1000"
})
@AutoConfigureMockMvc
class WatchPartyFlowTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @BeforeEach
    void stubKafka() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock()));
    }

    private SendResult<String, String> mock() {
        return org.mockito.Mockito.mock(SendResult.class);
    }

    @Test
    void nonSubscriberCannotCreateParty() throws Exception {
        mockMvc.perform(post("/api/v1/parties")
                        .header("X-User-Id", "host1")
                        .header("X-Subscribed", "false")
                        .contentType("application/json")
                        .content("""
                                {"contentId":"mv-001","mode":"VOD"}
                                """))
                .andExpect(status().isForbidden());
    }

    @Test
    void subscriberCanCreateParty() throws Exception {
        mockMvc.perform(post("/api/v1/parties")
                        .header("X-User-Id", "host1")
                        .header("X-Subscribed", "true")
                        .contentType("application/json")
                        .content("""
                                {"contentId":"mv-001","mode":"VOD"}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.partyId").exists())
                .andExpect(jsonPath("$.shareToken").exists());
    }

    @Test
    void inviteJoinReturnsSyncWithExpectedPosition() throws Exception {
        String token = createVodParty("host2");

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-Subscribed", "false")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"viewer"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.userId").exists())
                .andExpect(jsonPath("$.sync.expectedPositionMs").exists())
                .andExpect(jsonPath("$.sync.mode").value("VOD"));
    }

    @Test
    void pauseOnLivePartyReturnsBadRequest() throws Exception {
        String partyId = createLiveParty("host3");

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host3")
                        .contentType("application/json")
                        .content("""
                                {"action":"PAUSE"}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void joinAfterEndReturnsGone() throws Exception {
        String token = createVodParty("host4");
        String partyId = partyIdFromToken(token, "host4");

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/end")
                        .header("X-User-Id", "host4"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-Subscribed", "false")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"latecomer"}
                                """))
                .andExpect(status().isGone());
    }

    private String createVodParty(String hostId) throws Exception {
        String body = mockMvc.perform(post("/api/v1/parties")
                        .header("X-User-Id", hostId)
                        .header("X-Subscribed", "true")
                        .contentType("application/json")
                        .content("""
                                {"contentId":"mv-001","mode":"VOD"}
                                """))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).get("shareToken").asText();
    }

    private String createLiveParty(String hostId) throws Exception {
        String body = mockMvc.perform(post("/api/v1/parties")
                        .header("X-User-Id", hostId)
                        .header("X-Subscribed", "true")
                        .contentType("application/json")
                        .content("""
                                {"contentId":"live-001","mode":"LIVE"}
                                """))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).get("partyId").asText();
    }

    private String partyIdFromToken(String token, String hostId) throws Exception {
        String body = mockMvc.perform(get("/api/v1/invites/" + token))
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).get("partyId").asText();
    }
}
