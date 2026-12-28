package com.axiom;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ApiKeyRateLimiterTest {
    private final AtomicLong now = new AtomicLong(10_000);

    @Test
    void limitsEachKeyIndependentlyAndReportsRetryTime() {
        ApiKeyRateLimiter limiter = new ApiKeyRateLimiter(2, 60_000, 10, now::get);
        assertTrue(limiter.acquire("a").allowed());
        assertTrue(limiter.acquire("b").allowed());
        assertTrue(limiter.acquire("a").allowed());
        ApiKeyRateLimiter.Decision denied = limiter.acquire("a");
        assertFalse(denied.allowed());
        assertEquals(60, denied.retryAfterSeconds());
        assertTrue(limiter.acquire("b").allowed());
    }

    @Test
    void resetsAtWindowBoundary() {
        ApiKeyRateLimiter limiter = new ApiKeyRateLimiter(1, 1_000, 10, now::get);
        assertTrue(limiter.acquire("a").allowed());
        assertFalse(limiter.acquire("a").allowed());
        now.addAndGet(1_000);
        assertTrue(limiter.acquire("a").allowed());
    }

    @Test
    void evictsLeastRecentlyUsedKeysWithinBound() {
        ApiKeyRateLimiter limiter = new ApiKeyRateLimiter(1, 60_000, 2, now::get);
        assertTrue(limiter.acquire("a").allowed());
        assertTrue(limiter.acquire("b").allowed());
        assertTrue(limiter.acquire("a").allowed() == false);
        assertTrue(limiter.acquire("c").allowed());
        assertTrue(limiter.acquire("b").allowed());
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ApiKeyRateLimiter(0, 1, 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new ApiKeyRateLimiter(1, 0, 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new ApiKeyRateLimiter(1, 1, 0, now::get));
    }
}
