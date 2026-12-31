package com.axiom;

import static com.axiom.Main.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

final class SortDatasetSupport {
    private static final Semaphore IN_MEMORY_SORT_PERMIT = new Semaphore(1);
    private static final Semaphore EXTERNAL_SORT_PERMIT =
        new Semaphore(ExternalSortSupport.EXTERNAL_SORT_PERMITS, true);

    private SortDatasetSupport() {}

    static ObjectNode sortDataset(JsonNode a) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        String column = requiredText(a, "column");
        String sortType = requiredText(a, "sort_type").toLowerCase(Locale.ROOT);
        String order = requiredText(a, "order").toLowerCase(Locale.ROOT);
        long chunkMemoryBudgetBytes = sortChunkMemoryBudgetBytes(a);
        if (!Set.of("text", "numeric").contains(sortType))
            throw new IllegalArgumentException("sort_type은 text 또는 numeric이어야 합니다.");
        if (!Set.of("asc", "desc").contains(order))
            throw new IllegalArgumentException("order는 asc 또는 desc여야 합니다.");

        long inMemoryBudget = inMemorySortBudgetBytes();
        if (Files.size(input) <= 20L * 1024 * 1024 && IN_MEMORY_SORT_PERMIT.tryAcquire()) {
            try {
                inMemoryBudget = inMemorySortBudgetBytes();
                if (inMemoryBudget > 0) {
                    ObjectNode inMemory = sortDatasetInMemory(input, column, sortType, order, inMemoryBudget);
                    if (inMemory != null) return inMemory;
                }
            } finally {
                IN_MEMORY_SORT_PERMIT.release();
            }
        }

        long maxHeap = Runtime.getRuntime().maxMemory();
        long effectiveChunkBudgetBytes = ExternalSortSupport.effectiveChunkBudgetBytes(
            chunkMemoryBudgetBytes, maxHeap, ExternalSortSupport.EXTERNAL_SORT_PERMITS);
        boolean acquired;
        try {
            acquired = EXTERNAL_SORT_PERMIT.tryAcquire(ExternalSortSupport.PERMIT_WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("작업이 취소되었습니다.");
        }
        if (!acquired) {
            throw new IllegalStateException("다른 정렬 작업이 진행 중이라 "
                + ExternalSortSupport.PERMIT_WAIT_SECONDS + "초 안에 시작하지 못했습니다. 잠시 후 다시 시도하세요.");
        }
        try {
            return sortDatasetExternal(input, column, sortType, order, chunkMemoryBudgetBytes,
                effectiveChunkBudgetBytes, inMemoryBudget);
        } finally {
            EXTERNAL_SORT_PERMIT.release();
        }
    }

    private static ObjectNode sortDatasetExternal(Path input, String column, String sortType, String order,
                                                  long requestedChunkBudgetBytes, long chunkMemoryBudgetBytes,
                                                  long inMemoryBudget) throws IOException {
        CSVFormat inputFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        Files.createDirectories(Main.OUTPUT);
        Path tempDir = Files.createTempDirectory(Main.OUTPUT, "sort-runs-");
        List<Path> runFiles = new ArrayList<>();
        Path output = null;
        boolean completed = false;
        List<String> headers;
        int columnIndex;
        int maxChunkRowsUsed = 0;
        long maxRowMergeBytes = 0;
        long rowsSorted = 0;
        long runGenerationStarted = System.nanoTime();
        try {
            try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
                 CSVParser parser = inputFormat.parse(reader)) {
                headers = parser.getHeaderNames();
                validateCsvHeaders(headers);
                columnIndex = headers.indexOf(column);
                if (columnIndex < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
                List<String[]> chunk = new ArrayList<>(SortConfigurationSupport.CHUNK_ROWS);
                long chunkEstimatedMemoryBytes = 0;
                for (CSVRecord record : parser) {
                    checkCancellation();
                    String[] row = new String[headers.size()];
                    for (int i = 0; i < headers.size(); i++) row[i] = i < record.size() ? record.get(i) : "";
                    if ("numeric".equals(sortType)) parseFiniteSortNumber(row[columnIndex]);
                    chunk.add(row);
                    chunkEstimatedMemoryBytes += estimateSortRowMemory(row);
                    maxRowMergeBytes = Math.max(maxRowMergeBytes, ExternalSortSupport.estimateMergeRowBytes(row));
                    if (chunk.size() >= SortConfigurationSupport.CHUNK_ROWS || chunkEstimatedMemoryBytes >= chunkMemoryBudgetBytes) {
                        maxChunkRowsUsed = Math.max(maxChunkRowsUsed, chunk.size());
                        runFiles.add(writeSortRun(tempDir, headers, chunk, columnIndex, sortType, order));
                        chunk = new ArrayList<>(SortConfigurationSupport.CHUNK_ROWS);
                        chunkEstimatedMemoryBytes = 0;
                    }
                }
                if (!chunk.isEmpty()) {
                    maxChunkRowsUsed = Math.max(maxChunkRowsUsed, chunk.size());
                    runFiles.add(writeSortRun(tempDir, headers, chunk, columnIndex, sortType, order));
                }
            }
            long runGenerationMs = (System.nanoTime() - runGenerationStarted) / 1_000_000L;
            long mergeStarted = System.nanoTime();

            output = outputFile("sorted-" + UUID.randomUUID() + ".csv");
            final int sortIndex = columnIndex;
            final Path finalOutput = output;
            final List<String> runHeaders = headers;
            // Fan-in comes from this sort's share of the external pool (fixed fraction of max heap),
            // the widest row seen and the descriptor limit; it does not depend on live heap use.
            long mergeShareBytes = ExternalSortSupport.externalSortPoolBytes(Runtime.getRuntime().maxMemory())
                / ExternalSortSupport.EXTERNAL_SORT_PERMITS;
            long cursorBytes = ExternalSortSupport.mergeCursorBytes(maxRowMergeBytes);
            long maxDescriptors = maxFileDescriptors();
            int fanIn = ExternalSortSupport.maxFanIn(mergeShareBytes, cursorBytes, maxDescriptors,
                ExternalSortSupport.EXTERNAL_SORT_PERMITS);
            if (fanIn < 2) {
                throw new IllegalStateException("정렬 병합에 필요한 메모리 또는 파일 디스크립터가 부족합니다.");
            }
            ExternalSortSupport.RunIo runIo = new ExternalSortSupport.RunIo() {
                @Override public ExternalSortSupport.RowSource open(Path run) throws IOException {
                    return ExternalSortSupport.openBinaryRun(run, runHeaders.size());
                }
                @Override public ExternalSortSupport.RowSink create(Path target) throws IOException {
                    return target.equals(finalOutput)
                        ? new CsvRunSink(target, runHeaders, true)
                        : ExternalSortSupport.createBinaryRun(target);
                }
            };
            ExternalSortSupport.MergeStats mergeStats = ExternalSortSupport.merge(runFiles, output, tempDir,
                fanIn,
                (left, right) -> compareSortValues(left[sortIndex], right[sortIndex], sortType, order),
                runIo,
                "numeric".equals(sortType)
                    ? row -> "desc".equals(order)
                        ? -parseFiniteSortNumber(row[sortIndex])
                        : parseFiniteSortNumber(row[sortIndex])
                    : null,
                Main::checkCancellation);
            rowsSorted = mergeStats.rows();
            long mergeMs = (System.nanoTime() - mergeStarted) / 1_000_000L;
            ObjectNode result = JSON.createObjectNode();
            result.put("success", true);
            result.put("output_file", ROOT.relativize(output).toString());
            result.put("rows_sorted", rowsSorted);
            result.put("output_rows", rowsSorted);
            result.set("output_columns", JSON.valueToTree(headers));
            result.put("column", column);
            result.put("sort_type", sortType);
            result.put("order", order);
            result.put("sort_algorithm", "external_merge_sort");
            result.put("sort_chunk_rows", maxChunkRowsUsed);
            result.put("sort_chunk_requested_memory_budget_bytes", requestedChunkBudgetBytes);
            result.put("sort_chunk_memory_budget_bytes", chunkMemoryBudgetBytes);
            result.put("sort_external_pool_bytes", ExternalSortSupport.externalSortPoolBytes(Runtime.getRuntime().maxMemory()));
            result.put("sort_external_concurrency", ExternalSortSupport.EXTERNAL_SORT_PERMITS);
            result.put("sort_merge_fan_in", fanIn);
            result.put("sort_merge_fan_in_hard_cap", ExternalSortSupport.MAX_MERGE_FAN_IN);
            result.put("sort_merge_cursor_bytes_estimate", cursorBytes);
            result.put("sort_merge_estimated_memory_bytes", cursorBytes * Math.min(fanIn, Math.max(1, runFiles.size())));
            result.put("sort_merge_peak_open_files", mergeStats.peakOpenFiles());
            result.put("sort_merge_rewritten_runs", mergeStats.rewrittenRuns());
            result.put("sort_max_file_descriptors", maxDescriptors);
            result.put("sort_merge_passes", mergeStats.intermediatePasses());
            result.put("sort_merge_comparisons", mergeStats.comparisons());
            result.put("sort_numeric_key_extractions", mergeStats.numericKeyExtractions());
            result.put("sort_numeric_key_parse_baseline_estimate", mergeStats.comparisons() * 2L);
            result.put("sort_intermediate_files", mergeStats.intermediateFiles());
            result.put("sort_intermediate_merge_ms", mergeStats.intermediateMergeMs());
            result.put("sort_final_merge_ms", mergeStats.finalMergeMs());
            // Only the in-memory vs external decision uses this value; it does not limit the external sort.
            result.put("sort_memory_budget_bytes", inMemoryBudget);
            result.put("sort_memory_budget_scope", "in_memory_gate_only");
            result.put("sort_jvm_max_heap_bytes", Runtime.getRuntime().maxMemory());
            result.put("sort_runs", runFiles.size());
            result.put("sort_run_generation_ms", runGenerationMs);
            result.put("sort_merge_ms", mergeMs);
            completed = true;
            return result;
        } finally {
            // Also runs for Errors such as OutOfMemoryError; never leave a partial CSV advertised as output.
            if (!completed && output != null) {
                try { Files.deleteIfExists(output); } catch (IOException ignored) { }
            }
            for (Path run : runFiles) try { Files.deleteIfExists(run); } catch (IOException ignored) { }
            try (var paths = Files.walk(tempDir)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try { Files.deleteIfExists(path); } catch (IOException ignored) { }
                });
            } catch (IOException ignored) { }
        }
    }


    private static ObjectNode sortDatasetInMemory(Path input, String column, String sortType, String order,
                                                   long memoryBudgetBytes) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        List<String> headers;
        List<String[]> rows = new ArrayList<>();
        long estimatedMemoryBytes = 0;
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            headers = parser.getHeaderNames();
            validateCsvHeaders(headers);
            int index = headers.indexOf(column);
            if (index < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
            for (CSVRecord record : parser) {
                checkCancellation();
                String[] row = new String[headers.size()];
                for (int i = 0; i < row.length; i++) row[i] = i < record.size() ? record.get(i) : "";
                if ("numeric".equals(sortType)) parseFiniteSortNumber(row[index]);
                long rowEstimate = estimateSortRowMemory(row);
                estimatedMemoryBytes += rowEstimate;
                if (rows.size() >= 250_000 || (long) rows.size() * headers.size() >= 5_000_000
                    || estimatedMemoryBytes > memoryBudgetBytes) return null;
                rows.add(row);
            }
        }
        int index = headers.indexOf(column);
        rows.sort((left, right) -> compareSortValues(left[index], right[index], sortType, order));
        Path output = outputFile("sorted-" + UUID.randomUUID() + ".csv");
        try (Writer writer = new BufferedWriter(Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), 64 * 1024);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            printer.printRecord(headers);
            for (String[] row : rows) { checkCancellation(); printer.printRecord((Object[]) row); }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output); throw e;
        }
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.put("output_file", ROOT.relativize(output).toString());
        result.put("rows_sorted", rows.size());
        result.put("output_rows", rows.size());
        result.set("output_columns", JSON.valueToTree(headers));
        result.put("column", column);
        result.put("sort_type", sortType);
        result.put("order", order);
        result.put("sort_algorithm", "in_memory_sort");
        result.put("sort_runs", 0);
        result.put("sort_estimated_memory_bytes", estimatedMemoryBytes);
        result.put("sort_memory_budget_bytes", memoryBudgetBytes);
        result.put("sort_chunk_memory_budget_bytes", SortConfigurationSupport.DEFAULT_MEMORY_BUDGET_BYTES);
        result.put("sort_jvm_max_heap_bytes", Runtime.getRuntime().maxMemory());
        return result;
    }

    private static long estimateSortRowMemory(String[] row) {
        // Account conservatively for row references, String objects/backing arrays, parser copies and sort overhead.
        long estimate = 64L + (long) row.length * 256L;
        for (String value : row) estimate += 2L * value.length();
        return estimate;
    }

    private static Path writeSortRun(Path tempDir, List<String> headers, List<String[]> rows,
                                     int columnIndex, String sortType, String order) throws IOException {
        rows.sort((left, right) -> compareSortValues(left[columnIndex], right[columnIndex], sortType, order));
        Path run = Files.createTempFile(tempDir, "run-", ".run");
        try (ExternalSortSupport.RowSink sink = ExternalSortSupport.createBinaryRun(run)) {
            for (String[] row : rows) { checkCancellation(); sink.write(row); }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(run);
            throw e;
        }
        return run;
    }

    private static long maxFileDescriptors() {
        return ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.UnixOperatingSystemMXBean unix
            ? unix.getMaxFileDescriptorCount() : -1L;
    }


    private static final class CsvRunSink implements ExternalSortSupport.RowSink {
        private final CSVPrinter printer;

        CsvRunSink(Path file, List<String> headers, boolean createNew) throws IOException {
            Writer writer = createNew
                ? Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
                : Files.newBufferedWriter(file, StandardCharsets.UTF_8);
            CSVPrinter created;
            try {
                created = new CSVPrinter(writer, CSVFormat.DEFAULT);
                created.printRecord(headers);
            } catch (IOException | RuntimeException e) {
                try { writer.close(); } catch (IOException ignored) { }
                throw e;
            }
            this.printer = created;
        }

        @Override public void write(String[] row) throws IOException { printer.printRecord((Object[]) row); }

        @Override public void close() throws IOException { printer.close(); }
    }


}
