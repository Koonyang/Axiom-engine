package com.axiom;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

final class ApiKeyRateLimiter {
    record Decision(boolean allowed, long retryAfterSeconds) {}
    private record Window(long startedAt, int requests) {}
    private final int maxRequests;
    private final long windowMs;
    private final int maxKeys;
    private final LongSupplier clock;
    private final Map<String, Window> windows = new LinkedHashMap<>(16, 0.75f, true);

    ApiKeyRateLimiter(int maxRequests, long windowMs, int maxKeys, LongSupplier clock) {
        if (maxRequests <= 0 || windowMs <= 0 || maxKeys <= 0) {
            throw new IllegalArgumentException("Rate limiter bounds must be positive.");
        }
        this.maxRequests=maxRequests; this.windowMs=windowMs; this.maxKeys=maxKeys; this.clock=clock;
    }

    synchronized Decision acquire(String keyId) {
        if (keyId == null || keyId.isBlank()) throw new IllegalArgumentException("keyId is required");
        long now=clock.getAsLong();
        Window w=windows.get(keyId);
        if (w==null || now<w.startedAt() || now-w.startedAt()>=windowMs) {
            windows.put(keyId,new Window(now,1)); evict();
            return new Decision(true,0);
        }
        if (w.requests()>=maxRequests) {
            long left=windowMs-(now-w.startedAt());
            return new Decision(false,Math.max(1,(left+999)/1000));
        }
        windows.put(keyId,new Window(w.startedAt(),w.requests()+1)); evict();
        return new Decision(true,0);
    }
    private void evict() {
        while(windows.size()>maxKeys) { Iterator<String> i=windows.keySet().iterator(); i.next(); i.remove(); }
    }
}
