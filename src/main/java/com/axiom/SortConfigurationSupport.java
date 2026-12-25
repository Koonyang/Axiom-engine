package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;

final class SortConfigurationSupport {
    static final int CHUNK_ROWS = 5000;
    static final long DEFAULT_MEMORY_BUDGET_BYTES = 8L * 1024 * 1024;
    static final long MAX_MEMORY_BUDGET_BYTES = 32L * 1024 * 1024;
    private static final long MIN_MEMORY_BUDGET_BYTES = 1024L * 1024;

    private SortConfigurationSupport() {}

    static long memoryBudgetBytes(JsonNode arguments) {
        long requested = arguments.path("sort_chunk_memory_budget_bytes")
            .asLong(DEFAULT_MEMORY_BUDGET_BYTES);
        if (requested < MIN_MEMORY_BUDGET_BYTES || requested > MAX_MEMORY_BUDGET_BYTES) {
            throw new IllegalArgumentException("sort_chunk_memory_budget_bytes는 1MiB~32MiB 범위여야 합니다.");
        }
        return requested;
    }
}
