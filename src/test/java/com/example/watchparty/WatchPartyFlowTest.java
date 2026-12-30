package com.example.watchparty;

import com.example.watchparty.Models.Interaction;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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

    @Autowired
    private InteractionListener interactionListener;

    @MockitoSpyBean
    private SseRegistry sseRegistry;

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
                .andExpect(jsonPath("$.sync.mode").value("VOD"))
                .andExpect(jsonPath("$.deviceCount").value(1))
                .andExpect(jsonPath("$.sync.deviceCount").value(1))
                .andExpect(jsonPath("$.recentChat").isArray());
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
        String partyId = partyIdFromToken(token);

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

        verify(sseRegistry).completeParty(partyId);
    }

    @Test
    void playWithoutPositionResumesPausedVodAndIncrementsVersion() throws Exception {
        String token = createVodParty("host_resume");
        String partyId = partyIdFromToken(token);

        // Seek while paused to 45s -> version 1
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_resume")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK","positionMs":45000}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.anchorPositionMs").value(45000))
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andExpect(jsonPath("$.version").value(1));

        // PLAY without positionMs resumes at 45s -> version 2
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_resume")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.anchorPositionMs").value(45000))
                .andExpect(jsonPath("$.status").value("PLAYING"))
                .andExpect(jsonPath("$.version").value(2));

        // PAUSE -> version 3
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_resume")
                        .contentType("application/json")
                        .content("""
                                {"action":"PAUSE"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andExpect(jsonPath("$.version").value(3));

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "host_resume"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(3));
    }

    @Test
    void vodSeekValidatesPresenceAndBounds() throws Exception {
        String token = createVodParty("host_bounds");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_bounds")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK"}
                                """))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_bounds")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK","positionMs":-1}
                                """))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_bounds")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK","positionMs":7200001}
                                """))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_bounds")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY","positionMs":7200001}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void nonHostCannotControlPlaybackOrEndParty() throws Exception {
        String token = createVodParty("host_rbac");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "viewer_rbac")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Viewer"}
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "viewer_rbac")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/end")
                        .header("X-User-Id", "viewer_rbac"))
                .andExpect(status().isForbidden());
    }

    @Test
    void userCanRejoinAfterLeavingAndCallSync() throws Exception {
        String token = createVodParty("host_rejoin");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "viewer_rejoin")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Before Leave"}
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "viewer_rejoin"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "viewer_rejoin"))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "viewer_rejoin")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"After Rejoin"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceCount").value(1));

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "viewer_rejoin"))
                .andExpect(status().isOk());
    }

    @Test
    void hostDeviceRegisteredOnCreateAndExcludedFromJoinMetrics() throws Exception {
        JsonNode metricsBefore = getMetrics();
        long joinsBefore = metricsBefore.get("joins_total").asLong();
        long uniqueBefore = metricsBefore.get("unique_joiners").asLong();

        String body = mockMvc.perform(post("/api/v1/parties")
                        .header("X-User-Id", "host_dev")
                        .header("X-Subscribed", "true")
                        .header("X-Device-Id", "host-laptop")
                        .contentType("application/json")
                        .content("""
                                {"contentId":"mv-001","mode":"VOD"}
                                """))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        String partyId = objectMapper.readTree(body).get("partyId").asText();

        JsonNode metricsAfter = getMetrics();
        assertThat(metricsAfter.get("joins_total").asLong()).isEqualTo(joinsBefore);
        assertThat(metricsAfter.get("unique_joiners").asLong()).isEqualTo(uniqueBefore);

        // Leaving with an unregistered device does not end host session.
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "host_dev")
                        .header("X-Device-Id", "other-phone"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "host_dev"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceCount").value(1));

        // Leaving with the registered host device ends the host session.
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "host_dev")
                        .header("X-Device-Id", "host-laptop"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "host_dev"))
                .andExpect(status().isForbidden());
    }

    @Test
    void multiDeviceJoinKeepsSingleSessionAndBroadcastsPresenceEvents() throws Exception {
        String token = createVodParty("host_multi");
        String partyId = partyIdFromToken(token);
        clearInvocations(sseRegistry);

        long joinsBefore = getMetrics().get("joins_total").asLong();

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "viewer_multi")
                        .header("X-Device-Id", "phone")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Multi"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceCount").value(1))
                .andExpect(jsonPath("$.sync.deviceCount").value(1));

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "viewer_multi")
                        .header("X-Device-Id", "tv")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Multi TV"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceCount").value(2))
                .andExpect(jsonPath("$.sync.deviceCount").value(2));

        assertThat(getMetrics().get("joins_total").asLong()).isEqualTo(joinsBefore + 1);
        verify(sseRegistry, times(1)).broadcast(eq(partyId), eq("presence"), contains("\"joined\""));

        // Leave one device: user remains active, no left broadcast or SSE close.
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "viewer_multi")
                        .header("X-Device-Id", "phone"))
                .andExpect(status().isOk());

        verify(sseRegistry, never()).completeUser(partyId, "viewer_multi");
        verify(sseRegistry, never()).broadcast(eq(partyId), eq("presence"), contains("\"left\""));

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "viewer_multi"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceCount").value(1));

        // Leave final device: emits left presence and closes user's SSE connections.
        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "viewer_multi")
                        .header("X-Device-Id", "tv"))
                .andExpect(status().isOk());

        verify(sseRegistry, times(1)).broadcast(eq(partyId), eq("presence"), contains("\"left\""));
        verify(sseRegistry, times(1)).completeUser(partyId, "viewer_multi");
    }

    @Test
    void completeUserClosesOnlyLeavingUsersSseConnections() {
        SseRegistry registry = new SseRegistry();
        SseEmitter leavingEmitter = registry.subscribe("wp_sse", "u_leave");
        SseEmitter stayingEmitter = registry.subscribe("wp_sse", "u_stay");

        registry.completeUser("wp_sse", "u_leave");

        // On an uninitialized SseEmitter, send() throws IllegalStateException once complete() was called,
        // while an open emitter continues accepting events.
        assertThatThrownBy(() -> leavingEmitter.send(SseEmitter.event().name("ping").data("x")))
                .isInstanceOf(IllegalStateException.class);
        assertThatCode(() -> stayingEmitter.send(SseEmitter.event().name("ping").data("x")))
                .doesNotThrowAnyException();
    }

    @Test
    void liveSyncUsesCatalogBroadcastStartBeforeHostPlay() throws Exception {
        String partyId = createLiveParty("host_live_sync");

        String body = mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync")
                        .header("X-User-Id", "host_live_sync"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("LIVE"))
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andReturn().getResponse().getContentAsString();
        long beforePlayPos = objectMapper.readTree(body).get("expectedPositionMs").asLong();
        assertThat(beforePlayPos).isGreaterThan(0L);

        String afterBody = mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_live_sync")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PLAYING"))
                .andExpect(jsonPath("$.version").value(1))
                .andReturn().getResponse().getContentAsString();
        long afterPlayPos = objectMapper.readTree(afterBody).get("expectedPositionMs").asLong();
        assertThat(afterPlayPos).isGreaterThanOrEqualTo(beforePlayPos);
    }

    @Test
    void lateJoinReceivesLastFiftyChatMessagesInOrder() throws Exception {
        String token = createVodParty("host_chat_hist");
        String partyId = partyIdFromToken(token);

        for (int i = 1; i <= 55; i++) {
            Interaction msg = new Interaction("chat", partyId, "host_chat_hist", "host_chat_hist",
                    "msg-" + i, System.currentTimeMillis() + i);
            interactionListener.onMessage(objectMapper.writeValueAsString(msg));
        }

        String joinBody = mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "late_chatter")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Late"}
                                """))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        JsonNode recentChat = objectMapper.readTree(joinBody).get("recentChat");
        assertThat(recentChat).hasSize(50);
        assertThat(recentChat.get(0).get("value").asText()).isEqualTo("msg-6");
        assertThat(recentChat.get(49).get("value").asText()).isEqualTo("msg-55");
    }

    @Test
    void rateLimitReturnsTooManyRequestsAfterFiveInteractions() throws Exception {
        String token = createVodParty("host_rl");
        String partyId = partyIdFromToken(token);

        for (int i = 0; i < 5; i++) {
            mockMvc.perform(post("/api/v1/parties/" + partyId + "/reactions")
                            .header("X-User-Id", "host_rl")
                            .contentType("application/json")
                            .content("""
                                    {"emoji":"🔥"}
                                    """))
                    .andExpect(status().isAccepted());
        }

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/chat")
                        .header("X-User-Id", "host_rl")
                        .contentType("application/json")
                        .content("""
                                {"text":"sixth message"}
                                """))
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void kafkaFailureReturnsServiceUnavailable() throws Exception {
        String token = createVodParty("host_kfail");
        String partyId = partyIdFromToken(token);
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/reactions")
                        .header("X-User-Id", "host_kfail")
                        .contentType("application/json")
                        .content("""
                                {"emoji":"🔥"}
                                """))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void chatMessageDeliveredThroughListenerBroadcastsToSse() throws Exception {
        String token = createVodParty("host_chat_sse");
        String partyId = partyIdFromToken(token);
        clearInvocations(sseRegistry);

        Interaction msg = new Interaction("chat", partyId, "host_chat_sse", "host_chat_sse",
                "hello sse", System.currentTimeMillis());
        interactionListener.onMessage(objectMapper.writeValueAsString(msg));

        verify(sseRegistry).broadcast(eq(partyId), eq("chat"), contains("hello sse"));
    }

    @Test
    void playbackActionBroadcastsPlaybackEventToSse() throws Exception {
        String token = createVodParty("host_pb_sse");
        String partyId = partyIdFromToken(token);
        clearInvocations(sseRegistry);

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_pb_sse")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY","positionMs":1000}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(1));

        verify(sseRegistry).broadcast(eq(partyId), eq("playback"), contains("\"version\":1"));
    }

    @Test
    void outsidersCannotReadEventsOrSendInteractions() throws Exception {
        String token = createVodParty("host_outsider");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/events")
                        .header("X-User-Id", "outsider"))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/chat")
                        .header("X-User-Id", "outsider")
                        .contentType("application/json")
                        .content("""
                                {"text":"intruder"}
                                """))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/reactions")
                        .header("X-User-Id", "outsider")
                        .contentType("application/json")
                        .content("""
                                {"emoji":"🔥"}
                                """))
                .andExpect(status().isForbidden());
    }

    @Test
    void syncReturnsSeekCorrectionWhenDriftedAndNoneWithinTolerance() throws Exception {
        String token = createVodParty("host_drift");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_drift")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK","positionMs":50000}
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync?clientPositionMs=49500")
                        .header("X-User-Id", "host_drift"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.correction.action").value("NONE"));

        mockMvc.perform(get("/api/v1/parties/" + partyId + "/sync?clientPositionMs=10000")
                        .header("X-User-Id", "host_drift"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.correction.action").value("SEEK"))
                .andExpect(jsonPath("$.correction.targetMs").value(50000));
    }

    @Test
    void playbackAfterEndReturnsConflict() throws Exception {
        String token = createVodParty("host_ended_pb");
        String partyId = partyIdFromToken(token);

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/end")
                        .header("X-User-Id", "host_ended_pb"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_ended_pb")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isConflict());
    }

    @Test
    void emptyPlaybackBodyReturnsBadRequestOnVodAndLive() throws Exception {
        String vodToken = createVodParty("host_empty_vod");
        String vodPartyId = partyIdFromToken(vodToken);
        String livePartyId = createLiveParty("host_empty_live");

        mockMvc.perform(post("/api/v1/parties/" + vodPartyId + "/playback")
                        .header("X-User-Id", "host_empty_vod")
                        .contentType("application/json")
                        .content("{}"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post("/api/v1/parties/" + livePartyId + "/playback")
                        .header("X-User-Id", "host_empty_live")
                        .contentType("application/json")
                        .content("{}"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(get("/api/v1/parties/" + livePartyId + "/sync")
                        .header("X-User-Id", "host_empty_live"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(0));
    }

    @Test
    void hostWhoLeftCannotControlPlaybackAndRejoinIsExcludedFromJoinMetrics() throws Exception {
        String token = createVodParty("host_left_pb");
        String partyId = partyIdFromToken(token);

        long joinsBefore = getMetrics().get("joins_total").asLong();
        long uniqueBefore = getMetrics().get("unique_joiners").asLong();

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/leave")
                        .header("X-User-Id", "host_left_pb"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_left_pb")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isForbidden());

        mockMvc.perform(post("/api/v1/invites/" + token + "/join")
                        .header("X-User-Id", "host_left_pb")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Host Back"}
                                """))
                .andExpect(status().isOk());

        JsonNode metricsAfter = getMetrics();
        assertThat(metricsAfter.get("joins_total").asLong()).isEqualTo(joinsBefore);
        assertThat(metricsAfter.get("unique_joiners").asLong()).isEqualTo(uniqueBefore);

        mockMvc.perform(post("/api/v1/parties/" + partyId + "/playback")
                        .header("X-User-Id", "host_left_pb")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY"}
                                """))
                .andExpect(status().isOk());
    }

    @Test
    void lateJoinOnlyCountsAfterPlaybackHasStarted() throws Exception {
        // 1. Paused, never-played VOD after SEEK is NOT a late join.
        String vodToken = createVodParty("host_late_vod");
        String vodPartyId = partyIdFromToken(vodToken);
        mockMvc.perform(post("/api/v1/parties/" + vodPartyId + "/playback")
                        .header("X-User-Id", "host_late_vod")
                        .contentType("application/json")
                        .content("""
                                {"action":"SEEK","positionMs":30000}
                                """))
                .andExpect(status().isOk());

        double lateCountBefore = lateJoinCount(getMetrics());
        mockMvc.perform(post("/api/v1/invites/" + vodToken + "/join")
                        .header("X-User-Id", "viewer_before_play")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Early"}
                                """))
                .andExpect(status().isOk());
        assertThat(lateJoinCount(getMetrics())).isEqualTo(lateCountBefore);

        // 2. After host presses PLAY, joining past position 0 IS a late join.
        mockMvc.perform(post("/api/v1/parties/" + vodPartyId + "/playback")
                        .header("X-User-Id", "host_late_vod")
                        .contentType("application/json")
                        .content("""
                                {"action":"PLAY","positionMs":30000}
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/invites/" + vodToken + "/join")
                        .header("X-User-Id", "viewer_after_play")
                        .contentType("application/json")
                        .content("""
                                {"displayName":"Late"}
                                """))
                .andExpect(status().isOk());
        assertThat(lateJoinCount(getMetrics())).isEqualTo(lateCountBefore + 1);
    }

    private double lateJoinCount(JsonNode metrics) {
        return Math.round(metrics.get("late_join_share").asDouble() * metrics.get("joins_total").asLong());
    }

    private JsonNode getMetrics() throws Exception {
        String body = mockMvc.perform(get("/api/v1/metrics"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body);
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

    private String partyIdFromToken(String token) throws Exception {
        String body = mockMvc.perform(get("/api/v1/invites/" + token))
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).get("partyId").asText();
    }
}
