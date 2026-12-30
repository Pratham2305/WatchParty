package com.example.watchparty;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Keeps one list of SSE emitters per party and fans events out to all of them.
 * Broadcasting is best-effort: emitters whose send throws are dropped silently.
 */
@Component
public class SseRegistry {

    private record ClientEmitter(String userId, SseEmitter emitter) {
    }

    private final Map<String, List<ClientEmitter>> emittersByParty = new ConcurrentHashMap<>();

    public SseEmitter subscribe(String partyId, String userId) {
        SseEmitter emitter = new SseEmitter(0L);
        ClientEmitter entry = new ClientEmitter(userId, emitter);
        List<ClientEmitter> emitters = emittersByParty.computeIfAbsent(partyId, k -> new CopyOnWriteArrayList<>());
        emitters.add(entry);
        emitter.onCompletion(() -> emitters.remove(entry));
        emitter.onTimeout(() -> emitters.remove(entry));
        emitter.onError(e -> emitters.remove(entry));
        return emitter;
    }

    public void sendTo(SseEmitter emitter, String eventName, String data) {
        try {
            synchronized (emitter) {
                emitter.send(SseEmitter.event().name(eventName).data(data));
            }
        } catch (IOException | IllegalStateException e) {
            completeQuietlyWithError(emitter, e);
        }
    }

    public void broadcast(String partyId, String eventName, String data) {
        List<ClientEmitter> emitters = emittersByParty.get(partyId);
        if (emitters == null) {
            return;
        }
        for (ClientEmitter entry : List.copyOf(emitters)) {
            SseEmitter emitter = entry.emitter();
            try {
                synchronized (emitter) {
                    emitter.send(SseEmitter.event().name(eventName).data(data));
                }
            } catch (IOException | IllegalStateException e) {
                emitters.remove(entry);
            }
        }
    }

    /** Closes and removes all SSE connections belonging to one user inside a party. */
    public void completeUser(String partyId, String userId) {
        List<ClientEmitter> emitters = emittersByParty.get(partyId);
        if (emitters == null) {
            return;
        }
        for (ClientEmitter entry : List.copyOf(emitters)) {
            if (entry.userId().equals(userId)) {
                emitters.remove(entry);
                completeQuietly(entry.emitter());
            }
        }
    }

    /** Closes and removes all SSE connections for a party (called when the party ends). */
    public void completeParty(String partyId) {
        List<ClientEmitter> emitters = emittersByParty.remove(partyId);
        if (emitters == null) {
            return;
        }
        for (ClientEmitter entry : List.copyOf(emitters)) {
            completeQuietly(entry.emitter());
        }
    }

    /** Sends periodic SSE ping comments so dead connections are detected and dropped. */
    @Scheduled(fixedRate = 15_000)
    public void sendHeartbeats() {
        for (Map.Entry<String, List<ClientEmitter>> partyEntry : emittersByParty.entrySet()) {
            List<ClientEmitter> emitters = partyEntry.getValue();
            for (ClientEmitter entry : List.copyOf(emitters)) {
                SseEmitter emitter = entry.emitter();
                try {
                    synchronized (emitter) {
                        emitter.send(SseEmitter.event().comment("ping"));
                    }
                } catch (IOException | IllegalStateException e) {
                    emitters.remove(entry);
                }
            }
        }
    }

    private void completeQuietly(SseEmitter emitter) {
        try {
            synchronized (emitter) {
                emitter.complete();
            }
        } catch (IllegalStateException ignored) {
            // Already completed.
        }
    }

    private void completeQuietlyWithError(SseEmitter emitter, Exception error) {
        try {
            synchronized (emitter) {
                emitter.completeWithError(error);
            }
        } catch (IllegalStateException ignored) {
            // Already completed.
        }
    }
}
