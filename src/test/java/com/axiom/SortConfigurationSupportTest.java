package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SortConfigurationSupportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void appliesDefaultAndAcceptedMemoryBudgets() {
        assertEquals(8L * 1024 * 1024, SortConfigurationSupport.memoryBudgetBytes(JSON.createObjectNode()));
        assertEquals(1024L * 1024, SortConfigurationSupport.memoryBudgetBytes(
            JSON.createObjectNode().put("sort_chunk_memory_budget_bytes", 1024L * 1024)));
        assertEquals(32L * 1024 * 1024, SortConfigurationSupport.memoryBudgetBytes(
            JSON.createObjectNode().put("sort_chunk_memory_budget_bytes", 32L * 1024 * 1024)));
        assertEquals(5000, SortConfigurationSupport.CHUNK_ROWS);
    }

    @Test
    void rejectsBudgetsOutsideTheSupportedRange() {
        assertThrows(IllegalArgumentException.class, () -> SortConfigurationSupport.memoryBudgetBytes(
            JSON.createObjectNode().put("sort_chunk_memory_budget_bytes", 1024L * 1024 - 1)));
        assertThrows(IllegalArgumentException.class, () -> SortConfigurationSupport.memoryBudgetBytes(
            JSON.createObjectNode().put("sort_chunk_memory_budget_bytes", 32L * 1024 * 1024 + 1)));
    }
}
