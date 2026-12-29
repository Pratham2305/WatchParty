package com.example.watchparty;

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

    private final Map<String, List<SseEmitter>> emittersByParty = new ConcurrentHashMap<>();

    public SseEmitter subscribe(String partyId) {
        SseEmitter emitter = new SseEmitter(0L);
        List<SseEmitter> emitters = emittersByParty.computeIfAbsent(partyId, k -> new CopyOnWriteArrayList<>());
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        return emitter;
    }

    public void sendTo(SseEmitter emitter, String eventName, String data) {
        try {
            synchronized (emitter) {
                emitter.send(SseEmitter.event().name(eventName).data(data));
            }
        } catch (IOException | IllegalStateException e) {
            emitter.completeWithError(e);
        }
    }

    public void broadcast(String partyId, String eventName, String data) {
        List<SseEmitter> emitters = emittersByParty.get(partyId);
        if (emitters == null) {
            return;
        }
        for (SseEmitter emitter : List.copyOf(emitters)) {
            try {
                synchronized (emitter) {
                    emitter.send(SseEmitter.event().name(eventName).data(data));
                }
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
            }
        }
    }
}
