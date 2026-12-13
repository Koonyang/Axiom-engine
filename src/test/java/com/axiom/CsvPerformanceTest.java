package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Opt-in local benchmark for the documented 25 MiB CSV limit.
 *
 * Run with:
 *   gradle test -Daxiom.perf=true --tests com.axiom.CsvPerformanceTest
 *
 * This is deliberately excluded from normal CI because timings and heap
 * availability vary significantly between runners.
 */
@EnabledIfSystemProperty(named = "axiom.perf", matches = "true")
class CsvPerformanceTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void benchmarksFiveAndTwentyMiBCsvWorkloads() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));

        for (int targetMiB : List.of(5, 20)) {
            Path input = createDataset(targetMiB);
            List<Path> outputs = new ArrayList<>();
            try {
                long bytes = Files.size(input);
                long rows = countDataRows(input);
                System.out.printf("%nCSV benchmark: target=%d MiB, actual=%.2f MiB, rows=%d%n",
                    targetMiB, bytes / 1024.0 / 1024.0, rows);

                ObjectNode analyzeArgs = JSON.createObjectNode().put("file", input.getFileName().toString());
                ObjectNode analysis = timed("analyze_dataset", () -> invoke("analyze", analyzeArgs));
                outputs.add(outputPath(analysis));
                assertEquals(rows, analysis.path("rows").asLong());

                ObjectNode filterArgs = JSON.createObjectNode()
                    .put("file", input.getFileName().toString())
                    .put("column", "score").put("operator", ">=").put("value", "5000");
                ObjectNode filtered = timed("filter_dataset", () -> invoke("filter", filterArgs));
                outputs.add(outputPath(filtered));
                assertTrue(filtered.path("rows_kept").asLong() > 0);
                assertTrue(filtered.path("rows_kept").asLong() <= rows);

                ObjectNode groupArgs = JSON.createObjectNode()
                    .put("file", input.getFileName().toString())
                    .put("group_column", "department");
                ArrayNode aggregations = groupArgs.putArray("aggregations");
                aggregations.addObject().put("operation", "count");
                for (String operation : List.of("sum", "mean", "min", "max")) {
                    aggregations.addObject().put("operation", operation).put("numeric_column", "score");
                }
                ObjectNode grouped = timed("group_dataset (5 aggregations)",
                    () -> invoke("groupDataset", groupArgs));
                outputs.add(outputPath(grouped));
                assertEquals(10, grouped.path("group_count").asInt());

                ObjectNode sortArgs = JSON.createObjectNode()
                    .put("file", input.getFileName().toString())
                    .put("column", "score").put("sort_type", "numeric").put("order", "asc");
                ObjectNode sorted = timed("sort_dataset (numeric)", () -> invoke("sortDataset", sortArgs));
                outputs.add(outputPath(sorted));
                assertEquals(rows, sorted.path("rows_sorted").asLong());

                ObjectNode readArgs = JSON.createObjectNode()
                    .put("file", input.getFileName().toString()).put("offset", 0).put("limit", 500);
                ObjectNode page = timed("read_dataset_chunk (500 rows)",
                    () -> invoke("readDatasetChunk", readArgs));
                assertEquals(500, page.path("returned").asInt());

                for (Path output : outputs) {
                    assertTrue(Files.isRegularFile(output), "Missing generated output: " + output);
                    System.out.printf("  output %s: %.2f MiB%n", output.getFileName(),
                        Files.size(output) / 1024.0 / 1024.0);
                }
            } finally {
                for (Path output : outputs) Files.deleteIfExists(output);
                Files.deleteIfExists(input);
            }
        }
    }

    private static ObjectNode timed(String label, ThrowingSupplier<ObjectNode> action) throws Exception {
        System.gc();
        long heapBefore = usedHeap();
        long started = System.nanoTime();
        ObjectNode result = action.get();
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;
        long heapAfter = usedHeap();
        System.out.printf("  %-34s %8d ms, post-GC heap sample %+d MiB%n",
            label, elapsedMs, (heapAfter - heapBefore) / 1024 / 1024);
        return result;
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    private static ObjectNode invoke(String methodName, JsonNode args) throws Exception {
        Method method = Main.class.getDeclaredMethod(methodName, JsonNode.class);
        method.setAccessible(true);
        return (ObjectNode) method.invoke(null, args);
    }

    private static Path outputPath(JsonNode result) {
        String name = result.path("output_file").asText();
        assertFalse(name.isBlank(), "Operation did not return output_file");
        return Path.of(name);
    }

    private static Path createDataset(int targetMiB) throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "csv-perf-" + targetMiB + "-", ".csv");
        long targetBytes = targetMiB * 1024L * 1024L;
        String payload = "x".repeat(96);
        try (var writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
            String header = "id,department,score,payload\n";
            writer.write(header);
            long generatedBytes = header.length(); // Dataset is ASCII, so chars equal UTF-8 bytes.
            long row = 0;
            while (generatedBytes < targetBytes) {
                int department = (int) (row % 10);
                int score = (int) (row % 10000);
                String line = row + ",D" + department + "," + score + "," + payload + "\n";
                writer.write(line);
                generatedBytes += line.length();
                row++;
            }
        } catch (Exception e) {
            Files.deleteIfExists(input);
            throw e;
        }
        return input;
    }

    private static long countDataRows(Path input) throws Exception {
        try (var reader = Files.newBufferedReader(input, StandardCharsets.UTF_8)) {
            return reader.lines().skip(1).count();
        }
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }
}
