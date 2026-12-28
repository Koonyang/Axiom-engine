package com.axiom;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * Remembers recently verified API keys so a burst of MCP calls does not hit object storage each time.
 * Only successful checks are cached. Usage is counted here and drained by the owner in batches.
 */
final class AuthCache {
    static final int DEFAULT_MAX_ENTRIES = 4096;

    /** Returns who the key belongs to, or null when it is not valid. */
    interface Verifier { Caller verify() throws Exception; }

    private record Entry(String tokenHash, Caller caller, long expiresAt) {}

    private final long ttlMs;
    private final LongSupplier clock;
    private final int maxEntries;
    private final Object[] locks = new Object[32];
    /** Access-order LRU: an issued-key churn cannot grow this process-wide cache without bound. */
    private final Map<String, Entry> entries = new LinkedHashMap<>(16, 0.75f, true);
    private Map<String, Long> usage = new HashMap<>();

    AuthCache(long ttlMs, LongSupplier clock) {
        this(ttlMs, clock, DEFAULT_MAX_ENTRIES);
    }

    AuthCache(long ttlMs, LongSupplier clock, int maxEntries) {
        if (ttlMs <= 0) throw new IllegalArgumentException("ttlMs must be positive");
        if (maxEntries <= 0) throw new IllegalArgumentException("maxEntries must be positive");
        this.ttlMs = ttlMs;
        this.clock = clock;
        this.maxEntries = maxEntries;
        for (int i = 0; i < locks.length; i++) locks[i] = new Object();
    }

    /** Shared by verification and revocation, so a revoked key cannot be cached by a check already in flight. */
    Object lock(String id) { return locks[Math.floorMod(id.hashCode(), locks.length)]; }

    /** Null when the key is not valid. */
    Caller authenticate(String id, String tokenHash, Verifier verifier) throws Exception {
        Caller known = hit(id, tokenHash);
        if (known != null) return known;
        synchronized (lock(id)) {
            known = hit(id, tokenHash);
            if (known != null) return known;
            Caller caller = verifier.verify();
            if (caller == null) return null;
            synchronized (this) {
                entries.put(id, new Entry(tokenHash, caller, clock.getAsLong() + ttlMs));
                while (entries.size() > maxEntries) {
                    Iterator<String> oldest = entries.keySet().iterator();
                    oldest.next();
                    oldest.remove();
                }
                usage.merge(id, 1L, Long::sum);
            }
            return caller;
        }
    }

    private synchronized Caller hit(String id, String tokenHash) {
        Entry e = entries.get(id);
        if (e == null) return null;
        if (clock.getAsLong() >= e.expiresAt()) { entries.remove(id); return null; }
        if (!MessageDigest.isEqual(e.tokenHash().getBytes(StandardCharsets.US_ASCII),
                tokenHash.getBytes(StandardCharsets.US_ASCII))) return null;
        usage.merge(id, 1L, Long::sum);
        return e.caller();
    }

    synchronized void evict(String id) { entries.remove(id); }

    synchronized Map<String, Long> drainUsage() {
        Map<String, Long> out = usage;
        usage = new HashMap<>();
        return out;
    }

    synchronized void restoreUsage(String id, long count) { usage.merge(id, count, Long::sum); }
}
