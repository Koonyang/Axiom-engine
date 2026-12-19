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
    void benchmarkCanRetainSortedOutputForIndependentReadback() throws Exception {
        Method method = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        method.setAccessible(true);
        ObjectNode result = (ObjectNode) method.invoke(null,
            JSON.createObjectNode().put("size_mib", 5).put("retain_sort_output", true));
        assertTrue(result.path("all_checks_passed").asBoolean(), result.toPrettyString());
        assertTrue(result.path("sort_output_retained").asBoolean(), result.toPrettyString());
        String outputFile = result.path("sort_output_file").asText();
        assertTrue(outputFile.startsWith("data/output/"), outputFile);
        Path output = Path.of(outputFile);
        try {
            assertTrue(Files.exists(output), "retained sort output missing: " + output);
            ObjectNode readArgs = JSON.createObjectNode().put("file", outputFile)
                .put("offset", 0).put("limit", 10);
            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            ObjectNode chunk = (ObjectNode) read.invoke(null, readArgs);
            assertEquals(10, chunk.path("returned").asInt(), chunk.toPrettyString());
        } finally {
            Files.deleteIfExists(output);
        }
    }

    @Test
    void retainedBenchmarkOutputCanBeDeletedThroughOutputCleanupTool() throws Exception {
        Method benchmark = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        benchmark.setAccessible(true);
        ObjectNode result = (ObjectNode) benchmark.invoke(null,
            JSON.createObjectNode().put("size_mib", 5).put("retain_sort_output", true));
        String outputFile = result.path("sort_output_file").asText();
        assertTrue(outputFile.startsWith("data/output/"), outputFile);
        Path output = Path.of(outputFile);
        assertTrue(Files.exists(output), "retained sort output missing: " + output);
        Method delete = Main.class.getDeclaredMethod("deleteOutputDataset", JsonNode.class);
        delete.setAccessible(true);
        ObjectNode deleted = (ObjectNode) delete.invoke(null, JSON.createObjectNode().put("file", outputFile));
        assertTrue(deleted.path("success").asBoolean(), deleted.toPrettyString());
        assertTrue(!Files.exists(output), "output file should be deleted");
    }

    @Test
    void twentyFiveMiBAndWideColumnBenchmarksVerifyExternalSortFallback() throws Exception {
        Method method = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        method.setAccessible(true);
        ArrayNode results = JSON.createArrayNode();

        ObjectNode twentyFive = (ObjectNode) method.invoke(null,
            JSON.createObjectNode().put("size_mib", 25));
        assertTrue(twentyFive.path("all_checks_passed").asBoolean(),
            "25 MiB benchmark failed: " + twentyFive.toPrettyString());
        assertEquals("external_merge_sort", twentyFive.path("sort_algorithm").asText(),
            "25 MiB input must use external merge sort");
        assertHeapSamplingMetrics(twentyFive);
        assertExternalSortStabilityMetrics(twentyFive);
        results.add(twentyFive);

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
        assertHeapSamplingMetrics(wide);
        assertExternalSortStabilityMetrics(wide);
        results.add(wide);

        writeBenchmarkReport(results, "EXTERNAL_SORT_BENCHMARK_RESULTS");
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
            assertHeapSamplingMetrics(result);
            assertExternalSortStabilityMetrics(result);
            if ("in_memory_sort".equals(result.path("sort_algorithm").asText())) {
                assertTrue(result.path("sort_estimated_memory_bytes").asLong() > 0, result.toPrettyString());
                assertTrue(result.path("sort_estimated_memory_bytes").asLong() <= result.path("sort_memory_budget_bytes").asLong(), result.toPrettyString());
            }
            results.add(result);
        }
        writeBenchmarkReport(results, "PIPELINE_BENCHMARK_RESULTS");
    }

    private static void assertExternalSortStabilityMetrics(JsonNode result) {
        assertTrue(result.path("sort_stability_correct").asBoolean(),
            "external sort did not preserve equal-key input order: " + result.toPrettyString());
        if ("external_merge_sort".equals(result.path("sort_algorithm").asText())) {
            assertTrue(result.path("sort_merge_comparisons").asLong() > 0, result.toPrettyString());
            assertTrue(result.path("sort_numeric_key_extractions").asLong() >= result.path("sort_rows_actual").asLong(),
                result.toPrettyString());
            assertTrue(result.path("sort_numeric_key_parse_baseline_estimate").asLong()
                >= result.path("sort_numeric_key_extractions").asLong(), result.toPrettyString());
        }
    }

    private static void assertHeapSamplingMetrics(JsonNode result) {
        assertTrue(result.path("jvm_sampled_peak_heap_used_bytes").asLong() > 0,
            "sampled peak heap missing: " + result.toPrettyString());
        assertTrue(result.path("jvm_sampled_peak_heap_delta_bytes").asLong() >= 0,
            "sampled peak heap delta invalid: " + result.toPrettyString());
        assertEquals(5, result.path("heap_sampling_interval_ms").asInt(),
            "unexpected heap sampling interval: " + result.toPrettyString());
    }

    private static void writeBenchmarkReport(ArrayNode results, String label) throws Exception {
        Path report = Path.of("build", label.toLowerCase().replace('_', '-') + ".json");
        Files.createDirectories(report.getParent());
        String reportJson = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(results);
        Files.writeString(report, reportJson);
        System.out.println(label + "=" + reportJson);
    }
}
