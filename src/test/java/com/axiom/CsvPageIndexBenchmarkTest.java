package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.Reader;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Opt-in benchmark comparing indexed page reads with the pre-index full-scan strategy.
 * Run with: gradle test -Daxiom.perf=true --tests com.axiom.CsvPageIndexBenchmarkTest
 */
@EnabledIfSystemProperty(named = "axiom.perf", matches = "true")
class CsvPageIndexBenchmarkTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int PAGE_SIZE = 100;
    private static final int REPEATS = 3;

    @Test
    void comparesColdAndWarmIndexedPagesAgainstFullScanBaseline() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        ObjectNode report = JSON.createObjectNode();
        report.put("benchmark", "read_dataset_chunk_index_vs_full_scan");
        report.put("page_size", PAGE_SIZE);
        ArrayNode workloads = report.putArray("workloads");

        for (int targetMiB : List.of(5, 20)) {
            Path input = createDataset(targetMiB);
            try {
                long totalRows = countRows(input);
                long[] offsets = {0, (totalRows / 2 / 256) * 256, (totalRows * 9 / 10 / 256) * 256};
                ObjectNode workload = workloads.addObject();
                workload.put("target_mib", targetMiB);
                workload.put("actual_bytes", Files.size(input));
                workload.put("rows", totalRows);

                long coldStarted = System.nanoTime();
                ObjectNode cold = indexedRead(input, offsets[2]);
                long coldMs = elapsedMicros(coldStarted);
                assertEquals(PAGE_SIZE, cold.path("returned").asInt());
                workload.put("cold_index_build_and_tail_read_us", coldMs);

                ArrayNode pages = workload.putArray("pages");
                for (long offset : offsets) {
                    ObjectNode page = pages.addObject();
                    page.put("offset", offset);
                    ObjectNode indexed = indexedRead(input, offset);
                    ArrayNode indexedRows = (ArrayNode) indexed.path("rows");
                    ArrayNode baselineRows = baselineRead(input, offset);
                    assertEquals(baselineRows, indexedRows, "Indexed page differs from full-scan baseline at offset " + offset);

                    List<Long> indexedTimes = new ArrayList<>();
                    List<Long> baselineTimes = new ArrayList<>();
                    for (int i = 0; i < REPEATS; i++) {
                        long started = System.nanoTime();
                        ObjectNode actual = indexedRead(input, offset);
                        indexedTimes.add(elapsedMicros(started));
                        assertEquals(baselineRows, actual.path("rows"));

                        started = System.nanoTime();
                        ArrayNode baseline = baselineRead(input, offset);
                        baselineTimes.add(elapsedMicros(started));
                        assertEquals(baselineRows, baseline);
                    }
                    long indexedMedian = median(indexedTimes);
                    long baselineMedian = median(baselineTimes);
                    page.put("indexed_warm_median_us", indexedMedian);
                    page.put("full_scan_median_us", baselineMedian);
                    page.put("speedup_ratio", indexedMedian == 0 ? 0.0 : (double) baselineMedian / indexedMedian);
                }
                System.out.printf("CSV page index benchmark %dMiB (%d rows), cold-index=%dus%n",
                    targetMiB, totalRows, coldMs);
                for (JsonNode page : pages) {
                    System.out.printf("  offset=%d indexed=%dus baseline=%dus ratio=%.2fx%n",
                        page.path("offset").asLong(), page.path("indexed_warm_median_us").asLong(),
                        page.path("full_scan_median_us").asLong(), page.path("speedup_ratio").asDouble());
                }
            } finally {
                Files.deleteIfExists(input);
            }
        }

        Path reportPath = Path.of("build/csv-page-index-benchmark-results.json");
        Files.createDirectories(reportPath.getParent());
        JSON.writerWithDefaultPrettyPrinter().writeValue(reportPath.toFile(), report);
        assertTrue(workloads.size() == 2);
    }

    private static ObjectNode indexedRead(Path input, long offset) throws Exception {
        ObjectNode args = JSON.createObjectNode().put("file", input.getFileName().toString())
            .put("offset", offset).put("limit", PAGE_SIZE);
        Method method = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
        method.setAccessible(true);
        return (ObjectNode) method.invoke(null, args);
    }

    private static ArrayNode baselineRead(Path input, long offset) throws Exception {
        ArrayNode rows = JSON.createArrayNode();
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            long skipped = 0;
            for (CSVRecord record : parser) {
                if (skipped++ < offset) continue;
                if (rows.size() >= PAGE_SIZE) break;
                ArrayNode row = rows.addArray();
                for (int i = 0; i < headers.size(); i++) row.add(i < record.size() ? record.get(i) : "");
            }
        }
        return rows;
    }

    private static Path createDataset(int targetMiB) throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "page-index-" + targetMiB + "-", ".csv");
        long targetBytes = targetMiB * 1024L * 1024L;
        String payload = "p".repeat(96);
        try (var writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
            writer.write("id,department,score,payload\n");
            long bytes = "id,department,score,payload\n".length();
            long row = 0;
            while (bytes < targetBytes) {
                String line = row + ",D" + (row % 10) + "," + (row % 10000) + "," + payload + "\n";
                writer.write(line);
                bytes += line.length();
                row++;
            }
        } catch (Exception e) {
            Files.deleteIfExists(input);
            throw e;
        }
        return input;
    }

    private static long countRows(Path input) throws Exception {
        try (var reader = Files.newBufferedReader(input, StandardCharsets.UTF_8)) {
            return reader.lines().skip(1).count();
        }
    }

    private static long elapsedMicros(long started) {
        return (System.nanoTime() - started) / 1_000;
    }

    private static long median(List<Long> values) {
        Collections.sort(values);
        return values.get(values.size() / 2);
    }
}
