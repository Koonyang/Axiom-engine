package com.axiom;

import org.junit.jupiter.api.Test;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class ApiKeyRateLimiterTest {
    private final AtomicLong now=new AtomicLong(10_000);
    @Test void limitsKeysIndependentlyAndReportsRetry() {
        ApiKeyRateLimiter l=new ApiKeyRateLimiter(2,60_000,10,now::get);
        assertTrue(l.acquire("a").allowed()); assertTrue(l.acquire("b").allowed());
        assertTrue(l.acquire("a").allowed());
        var d=l.acquire("a"); assertFalse(d.allowed()); assertEquals(60,d.retryAfterSeconds());
        assertTrue(l.acquire("b").allowed());
    }
    @Test void resetsAtBoundary() {
        ApiKeyRateLimiter l=new ApiKeyRateLimiter(1,1_000,10,now::get);
        assertTrue(l.acquire("a").allowed()); assertFalse(l.acquire("a").allowed());
        now.addAndGet(1_000); assertTrue(l.acquire("a").allowed());
    }
    @Test void evictsLeastRecentlyUsedKeys() {
        ApiKeyRateLimiter l=new ApiKeyRateLimiter(1,60_000,2,now::get);
        assertTrue(l.acquire("a").allowed()); assertTrue(l.acquire("b").allowed());
        assertFalse(l.acquire("a").allowed()); assertTrue(l.acquire("c").allowed());
        assertTrue(l.acquire("b").allowed());
    }
    @Test void rejectsInvalidBounds() {
        assertThrows(IllegalArgumentException.class,()->new ApiKeyRateLimiter(0,1,1,now::get));
        assertThrows(IllegalArgumentException.class,()->new ApiKeyRateLimiter(1,0,1,now::get));
        assertThrows(IllegalArgumentException.class,()->new ApiKeyRateLimiter(1,1,0,now::get));
    }
}