package com.example.watchparty;

import com.example.watchparty.Models.CatalogItem;
import com.example.watchparty.Models.CreatePartyResponse;
import com.example.watchparty.Models.InvitePreview;
import com.example.watchparty.Models.JoinResponse;
import com.example.watchparty.Models.Mode;
import com.example.watchparty.Models.PlaybackActionType;
import com.example.watchparty.Models.PlaybackState;
import com.example.watchparty.Models.SyncPayload;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

/**
 * All REST endpoints for the watch party service. Thin by design: every
 * method extracts headers/body and delegates to a service.
 */
@RestController
@RequestMapping("/api/v1")
public class WatchPartyController {

    private final WatchPartyService watchPartyService;
    private final InteractionService interactionService;
    private final MetricsService metricsService;

    public WatchPartyController(WatchPartyService watchPartyService, InteractionService interactionService,
                                 MetricsService metricsService) {
        this.watchPartyService = watchPartyService;
        this.interactionService = interactionService;
        this.metricsService = metricsService;
    }

    @GetMapping("/catalog/search")
    public List<CatalogItem> searchCatalog(@RequestParam(required = false) String q) {
        return watchPartyService.searchCatalog(q);
    }

    @PostMapping("/parties")
    public ResponseEntity<CreatePartyResponse> createParty(@RequestHeader("X-User-Id") String userId,
                                                             @RequestHeader(value = "X-Subscribed", defaultValue = "false") boolean subscribed,
                                                             @RequestHeader(value = "X-Device-Id", required = false) String deviceId,
                                                             @RequestBody CreatePartyRequest body) {
        CreatePartyResponse response = watchPartyService.createParty(userId, subscribed, body.contentId(), body.mode(), deviceId);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @PostMapping("/parties/{id}/playback")
    public PlaybackState playback(@PathVariable String id, @RequestHeader("X-User-Id") String userId,
                                   @RequestBody PlaybackRequest body) {
        return watchPartyService.applyPlayback(id, userId, body.action(), body.positionMs());
    }

    @GetMapping("/parties/{id}/sync")
    public SyncPayload sync(@PathVariable String id, @RequestHeader("X-User-Id") String userId,
                             @RequestParam(required = false) Long clientPositionMs) {
        return watchPartyService.sync(id, userId, clientPositionMs);
    }

    @PostMapping("/parties/{id}/end")
    public ResponseEntity<Void> end(@PathVariable String id, @RequestHeader("X-User-Id") String userId) {
        watchPartyService.endParty(id, userId);
        return ResponseEntity.ok().build();
    }

    @GetMapping("/invites/{token}")
    public InvitePreview previewInvite(@PathVariable String token) {
        return watchPartyService.previewInvite(token);
    }

    @PostMapping("/invites/{token}/join")
    public JoinResponse joinInvite(@PathVariable String token,
                                    @RequestHeader(value = "X-User-Id", required = false) String userId,
                                    @RequestHeader(value = "X-Subscribed", defaultValue = "false") boolean subscribed,
                                    @RequestHeader(value = "X-Device-Id", required = false) String deviceId,
                                    @RequestBody(required = false) JoinRequest body) {
        String displayName = body == null ? null : body.displayName();
        return watchPartyService.joinInvite(token, userId, subscribed, displayName, deviceId);
    }

    @PostMapping("/parties/{id}/leave")
    public ResponseEntity<Void> leave(@PathVariable String id,
                                      @RequestHeader("X-User-Id") String userId,
                                      @RequestHeader(value = "X-Device-Id", required = false) String deviceId) {
        watchPartyService.leave(id, userId, deviceId);
        return ResponseEntity.ok().build();
    }

    @PostMapping("/parties/{id}/reactions")
    public ResponseEntity<Void> reaction(@PathVariable String id, @RequestHeader("X-User-Id") String userId,
                                          @RequestBody ReactionRequest body) {
        interactionService.sendReaction(id, userId, body.emoji());
        return ResponseEntity.status(HttpStatus.ACCEPTED).build();
    }

    @PostMapping("/parties/{id}/chat")
    public ResponseEntity<Void> chat(@PathVariable String id, @RequestHeader("X-User-Id") String userId,
                                      @RequestBody ChatRequest body) {
        interactionService.sendChat(id, userId, body.text());
        return ResponseEntity.status(HttpStatus.ACCEPTED).build();
    }

    @GetMapping(value = "/parties/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter events(@PathVariable String id, @RequestHeader("X-User-Id") String userId) {
        return watchPartyService.subscribeToEvents(id, userId);
    }

    @PostMapping("/webhooks/subscription-purchased")
    public ResponseEntity<Void> subscriptionPurchased(@RequestBody WebhookRequest body) {
        metricsService.recordPurchase(body.userId(), body.planId(), System.currentTimeMillis());
        return ResponseEntity.ok().build();
    }

    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        return metricsService.computeMetrics();
    }

    private record CreatePartyRequest(String contentId, Mode mode) {
    }

    private record PlaybackRequest(PlaybackActionType action, Long positionMs) {
    }

    private record JoinRequest(String displayName) {
    }

    private record ReactionRequest(String emoji) {
    }

    private record ChatRequest(String text) {
    }

    private record WebhookRequest(String userId, String planId) {
    }
}
