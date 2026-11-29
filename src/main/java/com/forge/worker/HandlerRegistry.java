package com.forge.worker;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;

@Component
public final class HandlerRegistry {
    private final Map<String, JobHandler> handlers;

    public HandlerRegistry(List<JobHandler> registrations) {
        var byKind = new HashMap<String, JobHandler>();
        for (JobHandler handler : registrations) {
            String kind = handler == null ? null : handler.kind();
            if (kind == null || kind.isBlank()) {
                throw new IllegalArgumentException("Handler must declare a nonblank kind");
            }
            if (byKind.putIfAbsent(kind, handler) != null) {
                throw new IllegalArgumentException("Duplicate handler kind: " + kind);
            }
        }
        handlers = Map.copyOf(byKind);
    }

    JobHandler resolve(String kind) {
        var handler = handlers.get(kind);
        if (handler == null) {
            throw new PermanentJobException("Unknown handler kind");
        }
        return handler;
    }
}
