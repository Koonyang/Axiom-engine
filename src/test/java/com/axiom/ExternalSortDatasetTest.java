package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ExternalSortDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void numericDescendingSortUsesMultipleRunsAndPreservesStableOrder() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "external-sort-", ".csv");
        Path output = null;
        try {
            try (var writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
                writer.write("id,score,payload\n");
                String payload = "x".repeat(2200);
                for (int i = 0; i < 10025; i++) writer.write(i + "," + (i % 11) + "," + payload + "\n");
            }

            ObjectNode result = invokeSort(input, "score", "numeric", "desc");
            assertEquals(10025, result.path("rows_sorted").asInt());
            assertEquals("external_merge_sort", result.path("sort_algorithm").asText());
            assertTrue(result.path("sort_runs").asInt() >= 3);
            assertTrue(result.path("sort_chunk_rows").asInt() > 0);
            assertTrue(result.path("sort_chunk_rows").asInt() <= 5000);
            assertTrue(result.path("sort_chunk_memory_budget_bytes").asLong() > 0);
            assertTrue(result.path("sort_memory_budget_bytes").asLong() >= 0);
            assertTrue(result.path("sort_run_generation_ms").asLong(-1) >= 0);
            assertTrue(result.path("sort_merge_ms").asLong(-1) >= 0);
            output = Path.of(result.path("output_file").asText());

            int previousScore = Integer.MAX_VALUE;
            int previousIdForScore = -1;
            long count = 0;
            try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                 CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                for (CSVRecord row : parser) {
                    int id = Integer.parseInt(row.get("id"));
                    int score = Integer.parseInt(row.get("score"));
                    assertTrue(score <= previousScore, "numeric values must be descending");
                    if (score == previousScore) {
                        assertTrue(id > previousIdForScore, "equal keys must retain source order");
                    } else {
                        previousIdForScore = -1;
                    }
                    previousScore = score;
                    previousIdForScore = id;
                    count++;
                }
            }
            assertEquals(10025, count);
            try (var paths = Files.list(Path.of("data/output"))) {
                assertFalse(paths.anyMatch(p -> p.getFileName().toString().startsWith("sort-runs-")),
                    "temporary sort directories must be removed");
            }
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void customChunkMemoryBudgetIsAppliedToExternalSort() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "external-sort-budget-", ".csv");
        Path output = null;
        long budget = 16L * 1024 * 1024;
        try {
            try (var writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
                writer.write("id,score,payload\n");
                String payload = "x".repeat(2200);
                for (int i = 0; i < 10025; i++) writer.write(i + "," + (i % 11) + "," + payload + "\n");
            }
            try (var reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
                 var parser = org.apache.commons.csv.CSVFormat.DEFAULT.builder()
                     .setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                assertEquals(3, parser.getHeaderNames().size(),
                    "custom-budget fixture must contain exactly three CSV columns");
            }
            ObjectNode result;
            try {
                result = invokeSort(input, "score", "numeric", "desc", budget);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause();
                if (cause != null) cause.printStackTrace(System.err);
                throw new AssertionError("Custom chunk-budget sort failed: "
                    + (cause == null ? e.getMessage() : cause.getClass().getSimpleName() + ": " + cause.getMessage()), cause);
            }
            assertEquals("external_merge_sort", result.path("sort_algorithm").asText());
            assertEquals(budget, result.path("sort_chunk_requested_memory_budget_bytes").asLong());
            long expectedEffective = ExternalSortSupport.effectiveChunkBudgetBytes(
                budget, Runtime.getRuntime().maxMemory(), ExternalSortSupport.EXTERNAL_SORT_PERMITS);
            assertEquals(expectedEffective, result.path("sort_chunk_memory_budget_bytes").asLong());
            assertTrue(result.path("sort_chunk_memory_budget_bytes").asLong() <= budget);
            assertEquals("in_memory_gate_only", result.path("sort_memory_budget_scope").asText());
            assertTrue(result.path("sort_chunk_rows").asInt() > 127);
            assertTrue(result.path("sort_runs").asInt() < 10025);
            assertEquals(10025, result.path("rows_sorted").asInt());
            output = Path.of(result.path("output_file").asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void customChunkMemoryBudgetRejectsUnsafeValues() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Path input = Files.createTempFile(Path.of("data/input"), "external-sort-budget-invalid-", ".csv");
        try {
            Files.writeString(input, "id,score\\n1,2\\n", StandardCharsets.UTF_8);
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> invokeSort(input, "score", "numeric", "asc", 64L * 1024 * 1024));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
        } finally {
            Files.deleteIfExists(input);
        }
    }

    @Test
    void textAscendingSortIsCaseInsensitiveAndStable() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "external-sort-text-", ".csv");
        Path output = null;
        try {
            Files.writeString(input, "id,label\n0,b\n1,A\n2,a\n3,B\n4,c\n", StandardCharsets.UTF_8);
            ObjectNode result = invokeSort(input, "label", "text", "asc");
            output = Path.of(result.path("output_file").asText());
            List<String> ids = new ArrayList<>();
            try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                 CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                for (CSVRecord row : parser) ids.add(row.get("id"));
            }
            assertEquals(List.of("1", "2", "0", "3", "4"), ids);
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }


    @Test
    void smallCsvUsesInMemorySortWithoutExternalRuns() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "memory-sort-", ".csv");
        Path output = null;
        try {
            Files.writeString(input, "id,score\n0,3\n1,1\n2,2\n3,1\n", StandardCharsets.UTF_8);
            ObjectNode result = invokeSort(input, "score", "numeric", "asc");
            assertEquals("in_memory_sort", result.path("sort_algorithm").asText());
            assertEquals(0, result.path("sort_runs").asInt());
            assertTrue(result.path("sort_estimated_memory_bytes").asLong() > 0);
            assertTrue(result.path("sort_estimated_memory_bytes").asLong() <= result.path("sort_memory_budget_bytes").asLong());
            output = Path.of(result.path("output_file").asText());
            List<String> ids = new ArrayList<>();
            try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                 CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                for (CSVRecord row : parser) ids.add(row.get("id"));
            }
            assertEquals(List.of("1", "3", "2", "0"), ids);
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void inMemorySortBudgetReservesHeapAndNeverExceedsQuarterOfMaxHeap() {
        long mib = 1024L * 1024L;
        assertEquals(32L * mib, Main.calculateInMemorySortBudgetBytes(128L * mib, 0));
        assertEquals(0L, Main.calculateInMemorySortBudgetBytes(128L * mib, 100L * mib));
        assertEquals(0L, Main.calculateInMemorySortBudgetBytes(0, 0));
        assertEquals(0L, Main.calculateInMemorySortBudgetBytes(128L * mib, -1));
        long budget = Main.calculateInMemorySortBudgetBytes(512L * mib, 100L * mib);
        assertTrue(budget > 0);
        assertTrue(budget <= 128L * mib);
    }

    @Test
    void numericSortRejectsNonNumericValuesAndCleansTemporaryFiles() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "external-sort-invalid-", ".csv");
        try {
            Files.writeString(input, "id,score\n1,10\n2,not-a-number\n", StandardCharsets.UTF_8);
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> invokeSort(input, "score", "numeric", "asc"));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
            try (var paths = Files.list(Path.of("data/output"))) {
                assertFalse(paths.anyMatch(p -> p.getFileName().toString().startsWith("sort-runs-")));
            }
        } finally {
            Files.deleteIfExists(input);
        }
    }

    private static final int WIDE_COLUMNS = 252;
    private static final int WIDE_ROWS = 4400;

    /** Over 20MiB so the in-memory path is skipped; 252 columns so a 1MiB chunk budget holds only ~14 rows (more runs than the hard fan-in cap). */
    private static Path writeWideCsv(String prefix) throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), prefix, ".csv");
        try (var writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
            StringBuilder header = new StringBuilder("score,id");
            for (int c = 2; c < WIDE_COLUMNS - 1; c++) header.append(",c").append(c);
            header.append(",payload\n");
            writer.write(header.toString());
            String payload = "p".repeat(5000);
            for (int i = 0; i < WIDE_ROWS; i++) {
                StringBuilder row = new StringBuilder().append(i % 7).append(',').append(i);
                for (int c = 2; c < WIDE_COLUMNS - 1; c++) row.append(",v");
                row.append(',').append(payload).append('\n');
                writer.write(row.toString());
            }
        }
        assertTrue(Files.size(input) > 20L * 1024 * 1024, "fixture must be too large for the in-memory path");
        return input;
    }

    private static void assertSortedDescendingAndStable(Path output) throws Exception {
        int previousScore = Integer.MAX_VALUE;
        int previousId = -1;
        long count = 0;
        try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            for (CSVRecord row : parser) {
                int id = Integer.parseInt(row.get("id"));
                int score = Integer.parseInt(row.get("score"));
                assertTrue(score <= previousScore, "scores must be descending");
                if (score == previousScore) assertTrue(id > previousId, "equal keys must keep source order");
                previousScore = score;
                previousId = id;
                count++;
            }
        }
        assertEquals(WIDE_ROWS, count);
    }

    private static void assertNoSortTempDirectories() throws Exception {
        try (var paths = Files.list(Path.of("data/output"))) {
            assertFalse(paths.anyMatch(p -> p.getFileName().toString().startsWith("sort-runs-")),
                "temporary sort-runs directories must be removed");
        }
    }

    @Test
    void moreRunsThanTheFanInAreMergedWithIntermediateFilesAndStayStable() throws Exception {
        Path input = writeWideCsv("external-sort-multipass-");
        Path output = null;
        try {
            ObjectNode result = invokeSort(input, "score", "numeric", "desc", 1024L * 1024);
            assertEquals("external_merge_sort", result.path("sort_algorithm").asText());
            int fanIn = result.path("sort_merge_fan_in").asInt();
            assertTrue(fanIn >= 2 && fanIn <= ExternalSortSupport.MAX_MERGE_FAN_IN, "fan-in was " + fanIn);
            assertTrue(result.path("sort_runs").asInt() > fanIn, "fixture must create more runs than the fan-in");
            assertTrue(result.path("sort_merge_peak_open_files").asInt() <= fanIn + 1);
            assertTrue(result.path("sort_merge_rewritten_runs").asInt() >= 2);
            assertTrue(result.path("sort_merge_passes").asInt() >= 1);
            assertTrue(result.path("sort_intermediate_files").asInt() >= 1);
            assertTrue(result.path("sort_intermediate_merge_ms").asLong(-1) >= 0);
            assertTrue(result.path("sort_final_merge_ms").asLong(-1) >= 0);
            assertEquals(WIDE_ROWS, result.path("rows_sorted").asInt());
            output = Path.of(result.path("output_file").asText());
            assertSortedDescendingAndStable(output);
            assertNoSortTempDirectories();
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void concurrentExternalSortsAllFinishAndReleaseTheirPermits() throws Exception {
        Path input = writeWideCsv("external-sort-concurrent-");
        List<Path> outputs = new ArrayList<>();
        int requests = ExternalSortSupport.EXTERNAL_SORT_PERMITS + 2;
        var pool = java.util.concurrent.Executors.newFixedThreadPool(requests);
        try {
            List<java.util.concurrent.Future<ObjectNode>> futures = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                futures.add(pool.submit(() -> invokeSort(input, "score", "numeric", "desc")));
            }
            for (var future : futures) {
                ObjectNode result = future.get(5, java.util.concurrent.TimeUnit.MINUTES);
                assertEquals("external_merge_sort", result.path("sort_algorithm").asText());
                assertEquals(ExternalSortSupport.EXTERNAL_SORT_PERMITS, result.path("sort_external_concurrency").asInt());
                outputs.add(Path.of(result.path("output_file").asText()));
            }
            for (Path output : outputs) assertSortedDescendingAndStable(output);
            java.lang.reflect.Field permit = Main.class.getDeclaredField("EXTERNAL_SORT_PERMIT");
            permit.setAccessible(true);
            assertEquals(ExternalSortSupport.EXTERNAL_SORT_PERMITS,
                ((java.util.concurrent.Semaphore) permit.get(null)).availablePermits());
            assertNoSortTempDirectories();
        } finally {
            pool.shutdownNow();
            Files.deleteIfExists(input);
            for (Path output : outputs) Files.deleteIfExists(output);
        }
    }

    @Test
    void failedExternalSortReleasesPermitAndRemovesTemporaryFiles() throws Exception {
        Path input = writeWideCsv("external-sort-failure-");
        try {
            // Unknown sort column fails after the permit is taken; nothing may leak.
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> invokeSort(input, "no_such_column", "numeric", "asc"));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
            java.lang.reflect.Field permit = Main.class.getDeclaredField("EXTERNAL_SORT_PERMIT");
            permit.setAccessible(true);
            assertEquals(ExternalSortSupport.EXTERNAL_SORT_PERMITS,
                ((java.util.concurrent.Semaphore) permit.get(null)).availablePermits());
            assertNoSortTempDirectories();
        } finally {
            Files.deleteIfExists(input);
        }
    }

    private static ObjectNode invokeSort(Path input, String column, String type, String order) throws Exception {
        return invokeSort(input, column, type, order, null);
    }

    private static ObjectNode invokeSort(Path input, String column, String type, String order, Long chunkBudget) throws Exception {
        Method method = Main.class.getDeclaredMethod("sortDataset", JsonNode.class);
        method.setAccessible(true);
        ObjectNode args = JSON.createObjectNode()
            .put("file", input.getFileName().toString())
            .put("column", column)
            .put("sort_type", type)
            .put("order", order);
        if (chunkBudget != null) args.put("sort_chunk_memory_budget_bytes", chunkBudget);
        return (ObjectNode) method.invoke(null, args);
    }
}
