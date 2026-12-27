package com.axiom;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * Remembers recently verified API keys so a burst of MCP calls does not hit object storage each time.
 * Only successful checks are cached. Usage is counted here and drained by the owner in batches.
 */
final class AuthCache {
    interface Verifier { boolean verify() throws Exception; }

    private record Entry(String tokenHash, long expiresAt) {}

    private final long ttlMs;
    private final LongSupplier clock;
    private final Object[] locks = new Object[32];
    private final Map<String, Entry> entries = new HashMap<>();
    private Map<String, Long> usage = new HashMap<>();

    AuthCache(long ttlMs, LongSupplier clock) {
        this.ttlMs = ttlMs;
        this.clock = clock;
        for (int i = 0; i < locks.length; i++) locks[i] = new Object();
    }

    /** Shared by verification and revocation, so a revoked key cannot be cached by a check already in flight. */
    Object lock(String id) { return locks[Math.floorMod(id.hashCode(), locks.length)]; }

    boolean authenticate(String id, String tokenHash, Verifier verifier) throws Exception {
        if (hit(id, tokenHash)) return true;
        synchronized (lock(id)) {
            if (hit(id, tokenHash)) return true;
            if (!verifier.verify()) return false;
            synchronized (this) {
                entries.put(id, new Entry(tokenHash, clock.getAsLong() + ttlMs));
                usage.merge(id, 1L, Long::sum);
            }
            return true;
        }
    }

    private synchronized boolean hit(String id, String tokenHash) {
        Entry e = entries.get(id);
        if (e == null) return false;
        if (clock.getAsLong() >= e.expiresAt()) { entries.remove(id); return false; }
        if (!MessageDigest.isEqual(e.tokenHash().getBytes(StandardCharsets.US_ASCII),
                tokenHash.getBytes(StandardCharsets.US_ASCII))) return false;
        usage.merge(id, 1L, Long::sum);
        return true;
    }

    synchronized void evict(String id) { entries.remove(id); }

    synchronized Map<String, Long> drainUsage() {
        Map<String, Long> out = usage;
        usage = new HashMap<>();
        return out;
    }

    synchronized void restoreUsage(String id, long count) { usage.merge(id, count, Long::sum); }
}
