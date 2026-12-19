package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;

class PipelineBenchmarkTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    @Test
    void twentyFiveMiBAndWideColumnBenchmarksVerifyExternalSortFallback() throws Exception {
        Method method = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        method.setAccessible(true);

        ObjectNode twentyFive = (ObjectNode) method.invoke(null,
            JSON.createObjectNode().put("size_mib", 25));
        assertTrue(twentyFive.path("all_checks_passed").asBoolean(),
            "25 MiB benchmark failed: " + twentyFive.toPrettyString());
        assertTrue(twentyFive.path("sort_algorithm").asText().equals("external_merge_sort"),
            "25 MiB input must use external merge sort");

        ObjectNode wide = (ObjectNode) method.invoke(null,
            JSON.createObjectNode().put("size_mib", 20).put("wide_columns", 252));
        assertTrue(wide.path("all_checks_passed").asBoolean(),
            "Wide benchmark failed: " + wide.toPrettyString());
        assertEquals(256, wide.path("total_columns").asInt());
        assertTrue(wide.path("pipeline_skipped").asBoolean());
        assertEquals("external_merge_sort", wide.path("sort_algorithm").asText());
        assertTrue(wide.path("sort_chunk_rows").asInt() < 5000,
            "wide CSVs must use smaller memory-bounded external sort chunks");
        assertTrue(wide.path("jvm_max_heap_bytes").asLong() > 0);
        assertTrue(wide.path("jvm_heap_pool_peak_sum_bytes").asLong() > 0);
        assertTrue(wide.path("jvm_sampled_peak_heap_used_bytes").asLong() > 0);
        assertTrue(wide.path("jvm_sampled_peak_heap_delta_bytes").asLong() >= 0);
        assertEquals(5, wide.path("heap_sampling_interval_ms").asInt());
    }

    @Test
    void fiveAndTwentyMiBBenchmarksVerifyPipelineAndCaptureTimings() throws Exception {
        Method method = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        method.setAccessible(true);
        ArrayNode results = JSON.createArrayNode();
        for (int size : new int[] {5, 20}) {
            ObjectNode result = (ObjectNode) method.invoke(null, JSON.createObjectNode().put("size_mib", size));
            assertTrue(result.path("all_checks_passed").asBoolean(), "Benchmark " + size + " MiB failed: " + result.toPrettyString());
            assertTrue(result.path("sort_memory_budget_bytes").asLong() >= 0, result.toPrettyString());
            assertTrue(result.path("sort_chunk_memory_budget_bytes").asLong() > 0, result.toPrettyString());
            assertTrue(result.path("jvm_sampled_peak_heap_used_bytes").asLong() > 0, result.toPrettyString());
            assertTrue(result.path("heap_sampling_interval_ms").asInt() == 5, result.toPrettyString());
            if ("in_memory_sort".equals(result.path("sort_algorithm").asText())) {
                assertTrue(result.path("sort_estimated_memory_bytes").asLong() > 0, result.toPrettyString());
                assertTrue(result.path("sort_estimated_memory_bytes").asLong() <= result.path("sort_memory_budget_bytes").asLong(), result.toPrettyString());
            }
            results.add(result);
        }
        Path report = Path.of("build", "benchmark-results.json");
        Files.createDirectories(report.getParent());
        String reportJson = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(results);
        Files.writeString(report, reportJson);
        System.out.println("PIPELINE_BENCHMARK_RESULTS=" + reportJson);
    }
}
