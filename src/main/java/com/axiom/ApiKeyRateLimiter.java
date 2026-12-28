package com.axiom;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/** Bounded per-API-key fixed-window request limiter for the HTTP transport. */
final class ApiKeyRateLimiter {
    record Decision(boolean allowed, long retryAfterSeconds) {}

    private record Window(long startedAt, int requests) {}

    private final int maxRequests;
    private final long windowMs;
    private final int maxKeys;
    private final LongSupplier clock;
    private final Map<String, Window> windows = new LinkedHashMap<>(16, 0.75f, true);

    ApiKeyRateLimiter(int maxRequests, long windowMs, int maxKeys, LongSupplier clock) {
        if (maxRequests <= 0) throw new IllegalArgumentException("maxRequests must be positive");
        if (windowMs <= 0) throw new IllegalArgumentException("windowMs must be positive");
        if (maxKeys <= 0) throw new IllegalArgumentException("maxKeys must be positive");
        this.maxRequests = maxRequests;
        this.windowMs = windowMs;
        this.maxKeys = maxKeys;
        this.clock = clock;
    }

    synchronized Decision acquire(String keyId) {
        if (keyId == null || keyId.isBlank()) throw new IllegalArgumentException("keyId is required");
        long now = clock.getAsLong();
        Window current = windows.get(keyId);
        if (current == null || now < current.startedAt() || now - current.startedAt() >= windowMs) {
            windows.put(keyId, new Window(now, 1));
            evictOverflow();
            return new Decision(true, 0);
        }
        if (current.requests() >= maxRequests) {
            long remaining = windowMs - (now - current.startedAt());
            return new Decision(false, Math.max(1, (remaining + 999) / 1000));
        }
        windows.put(keyId, new Window(current.startedAt(), current.requests() + 1));
        evictOverflow();
        return new Decision(true, 0);
    }

    private void evictOverflow() {
        while (windows.size() > maxKeys) {
            Iterator<String> oldest = windows.keySet().iterator();
            oldest.next();
            oldest.remove();
        }
    }
}
