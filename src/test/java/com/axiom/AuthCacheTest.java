package com.axiom;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class AuthCacheTest {
    private final AtomicLong now = new AtomicLong();
    private final AtomicInteger checks = new AtomicInteger();
    private final AuthCache cache = new AuthCache(1000, now::get);

    private boolean auth(String hash, boolean valid) throws Exception {
        return cache.authenticate("id", hash, () -> { checks.incrementAndGet(); return valid ? Caller.EVE : null; }) == Caller.EVE;
    }

    @Test
    void checksStorageOncePerTtlAndCountsEveryUse() throws Exception {
        for (int i = 0; i < 5; i++) assertTrue(auth("h", true));
        assertEquals(1, checks.get());
        now.set(1000);
        assertTrue(auth("h", true));
        assertEquals(2, checks.get());
        assertEquals(Map.of("id", 6L), cache.drainUsage());
        assertEquals(Map.of(), cache.drainUsage());
    }

    @Test
    void neverAcceptsWrongRevokedOrFailedKeysFromCache() throws Exception {
        assertTrue(auth("h", true));
        assertFalse(auth("other", false));
        assertTrue(auth("h", false), "still cached");
        cache.evict("id");
        assertFalse(auth("h", false));
        assertFalse(auth("h", false));
        assertEquals(4, checks.get(), "failures are not cached");
    }
}
