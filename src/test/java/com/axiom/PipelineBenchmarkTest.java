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

class PipelineBenchmarkTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    @Test
    void fiveAndTwentyMiBBenchmarksVerifyPipelineAndCaptureTimings() throws Exception {
        Method method = Main.class.getDeclaredMethod("benchmarkDataset", JsonNode.class);
        method.setAccessible(true);
        ArrayNode results = JSON.createArrayNode();
        for (int size : new int[] {5, 20}) {
            ObjectNode result = (ObjectNode) method.invoke(null, JSON.createObjectNode().put("size_mib", size));
            assertTrue(result.path("all_checks_passed").asBoolean(), "Benchmark " + size + " MiB failed: " + result.toPrettyString());
            results.add(result);
        }
        Path report = Path.of("build", "benchmark-results.json");
        Files.createDirectories(report.getParent());
        String reportJson = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(results);
        Files.writeString(report, reportJson);
        System.out.println("PIPELINE_BENCHMARK_RESULTS=" + reportJson);
    }
}
