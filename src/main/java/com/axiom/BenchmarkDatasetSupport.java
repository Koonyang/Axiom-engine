package com.axiom;

import static com.axiom.Main.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

final class BenchmarkDatasetSupport {
    private BenchmarkDatasetSupport() {}

static ObjectNode run(JsonNode a) throws IOException {
        int sizeMiB = a.path("size_mib").asInt(0);
        int wideColumns = a.path("wide_columns").asInt(0);
        boolean retainSortOutput = a.path("retain_sort_output").asBoolean(false);
        if (sizeMiB != 5 && sizeMiB != 20 && sizeMiB != 25) {
            throw new IllegalArgumentException("size_mib는 5, 20 또는 25만 지원합니다.");
        }
        if (wideColumns < 0 || wideColumns > 252) {
            throw new IllegalArgumentException("wide_columns는 0~252 범위여야 합니다.");
        }
        long benchmarkHeapBefore = usedHeap();
        long benchmarkPeakBefore = heapPoolPeakSum();
        long benchmarkMaxHeap = Runtime.getRuntime().maxMemory();
        AtomicBoolean heapSampling = new AtomicBoolean(true);
        AtomicLong sampledPeakHeap = new AtomicLong(benchmarkHeapBefore);
        Thread heapSampler = new Thread(() -> {
            while (heapSampling.get()) {
                sampledPeakHeap.accumulateAndGet(usedHeap(), Math::max);
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
        }, "axiom-benchmark-heap-sampler");
        heapSampler.setDaemon(true);
        heapSampler.start();
        Files.createDirectories(INPUT);
        Files.createDirectories(OUTPUT);
        Path input = Files.createTempFile(INPUT, "axiom-benchmark-", ".csv");
        List<Path> generatedOutputs = new ArrayList<>();
        long targetBytes = sizeMiB * 1024L * 1024L;
        long bytes = 0;
        long rows = 0;
        long expectedFiltered = 0;
        try {
            try (BufferedWriter writer = Files.newBufferedWriter(input, StandardCharsets.UTF_8)) {
                StringBuilder headerBuilder = new StringBuilder("id,department,score,payload");
                for (int c = 0; c < wideColumns; c++) headerBuilder.append(",extra_").append(c);
                String header = headerBuilder.append('\n').toString();
                writer.write(header);
                bytes += header.getBytes(StandardCharsets.UTF_8).length;
                String payload = "x".repeat(96);
                while (true) {
                    long id = rows + 1;
                    int score = (int) (rows % 10000);
                    StringBuilder rowBuilder = new StringBuilder()
                        .append(id).append(",D").append(rows % 10).append(",").append(score).append(",").append(payload);
                    for (int c = 0; c < wideColumns; c++) rowBuilder.append(",x");
                    String row = rowBuilder.append('\n').toString();
                    long rowBytes = row.getBytes(StandardCharsets.UTF_8).length;
                    if (bytes + rowBytes > targetBytes) break;
                    writer.write(row);
                    bytes += rowBytes;
                    rows++;
                    if (score >= 5000) expectedFiltered++;
                }
            }
            String filename = input.getFileName().toString();
            ArrayNode measurements = JSON.createArrayNode();
            ObjectNode result = JSON.createObjectNode();
            result.put("size_mib_requested", sizeMiB);
            result.put("wide_columns", wideColumns);
            result.put("total_columns", 4 + wideColumns);
            result.put("input_bytes", Files.size(input));
            result.put("jvm_max_heap_bytes", benchmarkMaxHeap);
            result.put("input_rows", rows);
            result.put("expected_filtered_rows", expectedFiltered);
            result.put("expected_group_count", 10);

            ObjectNode analyzeArgs = JSON.createObjectNode().put("file", filename);
            long beforeHeap = usedHeap();
            long started = System.nanoTime();
            ObjectNode analyzed = analyze(analyzeArgs);
            addMeasurement(measurements, "analyze", started, beforeHeap, usedHeap(), analyzed);
            long analyzedRows = analyzed.path("rows").asLong(-1);
            result.put("analyze_rows_actual", analyzedRows);
            result.put("analyze_correct", analyzedRows == rows);
            rememberOutput(generatedOutputs, analyzed);

            ObjectNode filterArgs = JSON.createObjectNode().put("file", filename)
                .put("column", "score").put("operator", ">=").put("value", "5000");
            beforeHeap = usedHeap();
            started = System.nanoTime();
            ObjectNode filtered = filter(filterArgs);
            addMeasurement(measurements, "filter", started, beforeHeap, usedHeap(), filtered);
            long actualFiltered = filtered.path("rows_kept").asLong(-1);
            result.put("filter_rows_actual", actualFiltered);
            result.put("filter_correct", actualFiltered == expectedFiltered);
            rememberOutput(generatedOutputs, filtered);

            ObjectNode groupArgs = JSON.createObjectNode().put("file", filename).put("group_column", "department");
            ArrayNode aggs = groupArgs.putArray("aggregations");
            aggs.addObject().put("operation", "count");
            aggs.addObject().put("operation", "sum").put("numeric_column", "score");
            aggs.addObject().put("operation", "mean").put("numeric_column", "score");
            aggs.addObject().put("operation", "min").put("numeric_column", "score");
            aggs.addObject().put("operation", "max").put("numeric_column", "score");
            beforeHeap = usedHeap();
            started = System.nanoTime();
            ObjectNode grouped = groupDataset(groupArgs);
            addMeasurement(measurements, "group", started, beforeHeap, usedHeap(), grouped);
            long actualGroups = grouped.path("group_count").asLong(grouped.path("groups").size());
            result.put("group_count_actual", actualGroups);
            result.put("group_count_correct", actualGroups == 10);
            rememberOutput(generatedOutputs, grouped);

            ObjectNode sortArgs = JSON.createObjectNode().put("file", filename)
                .put("column", "score").put("sort_type", "numeric").put("order", "desc");
            if (a.has("sort_chunk_memory_budget_bytes"))
                sortArgs.put("sort_chunk_memory_budget_bytes", sortChunkMemoryBudgetBytes(a));
            beforeHeap = usedHeap();
            started = System.nanoTime();
            ObjectNode sorted = sortDataset(sortArgs);
            addMeasurement(measurements, "sort", started, beforeHeap, usedHeap(), sorted);
            long sortedRows = sorted.path("rows_sorted").asLong(-1);
            Path sortedOutput = ROOT.resolve(sorted.path("output_file").asText()).normalize();
            boolean sortOrderCorrect = isSortedCsv(sortedOutput, "score", "numeric", "desc");
            boolean sortStabilityCorrect = isStableNumericCsv(sortedOutput, "score", "id", "desc");
            result.put("sort_rows_actual", sortedRows);
            result.put("sort_order_correct", sortOrderCorrect);
            result.put("sort_stability_correct", sortStabilityCorrect);
            result.put("sort_correct", sortedRows == rows && sortOrderCorrect && sortStabilityCorrect);
            result.put("sort_algorithm", sorted.path("sort_algorithm").asText());
            result.put("sort_runs", sorted.path("sort_runs").asInt());
            result.put("sort_chunk_rows", sorted.path("sort_chunk_rows").asInt());
            result.put("sort_memory_budget_bytes", sorted.path("sort_memory_budget_bytes").asLong(-1));
            result.put("sort_estimated_memory_bytes", sorted.path("sort_estimated_memory_bytes").asLong(-1));
            result.put("sort_chunk_memory_budget_bytes", sorted.path("sort_chunk_memory_budget_bytes").asLong(-1));
            result.put("sort_run_generation_ms", sorted.path("sort_run_generation_ms").asLong(-1));
            result.put("sort_merge_ms", sorted.path("sort_merge_ms").asLong(-1));
            result.put("sort_chunk_requested_memory_budget_bytes", sorted.path("sort_chunk_requested_memory_budget_bytes").asLong(-1));
            result.put("sort_merge_fan_in", sorted.path("sort_merge_fan_in").asInt(-1));
            result.put("sort_merge_cursor_bytes_estimate", sorted.path("sort_merge_cursor_bytes_estimate").asLong(-1));
            result.put("sort_merge_estimated_memory_bytes", sorted.path("sort_merge_estimated_memory_bytes").asLong(-1));
            result.put("sort_merge_peak_open_files", sorted.path("sort_merge_peak_open_files").asInt(-1));
            result.put("sort_merge_rewritten_runs", sorted.path("sort_merge_rewritten_runs").asInt(-1));
            result.put("sort_max_file_descriptors", sorted.path("sort_max_file_descriptors").asLong(-1));
            result.put("sort_merge_passes", sorted.path("sort_merge_passes").asInt(-1));
            result.put("sort_merge_comparisons", sorted.path("sort_merge_comparisons").asLong(-1));
            result.put("sort_numeric_key_extractions", sorted.path("sort_numeric_key_extractions").asLong(-1));
            result.put("sort_numeric_key_parse_baseline_estimate", sorted.path("sort_numeric_key_parse_baseline_estimate").asLong(-1));
            if (retainSortOutput) {
                result.put("sort_output_retained", true);
                result.put("sort_output_file", sorted.path("output_file").asText());
            } else {
                result.put("sort_output_retained", false);
            }
            result.put("sort_intermediate_files", sorted.path("sort_intermediate_files").asInt(-1));
            result.put("sort_intermediate_merge_ms", sorted.path("sort_intermediate_merge_ms").asLong(-1));
            result.put("sort_final_merge_ms", sorted.path("sort_final_merge_ms").asLong(-1));
            if (!retainSortOutput) rememberOutput(generatedOutputs, sorted);

            boolean pipelineEligible = rows * (4L + wideColumns) <= 5_000_000L;
            if (pipelineEligible) {
            ObjectNode pipelineArgs = JSON.createObjectNode().put("file", filename);
            pipelineArgs.putArray("filters").addObject()
                .put("column", "score").put("operator", "gte").put("value", "5000");
            pipelineArgs.put("condition_logic", "and");
            ObjectNode pipelineGroup = pipelineArgs.putObject("group").put("group_column", "department");
            ArrayNode pipelineAggregations = pipelineGroup.putArray("aggregations");
            pipelineAggregations.addObject().put("operation", "count");
            pipelineAggregations.addObject().put("operation", "sum").put("numeric_column", "score");
            pipelineArgs.putObject("sort").put("column", "score_sum").put("sort_type", "numeric").put("order", "desc");
            beforeHeap = usedHeap();
            started = System.nanoTime();
            ObjectNode pipelined = pipelineDataset(pipelineArgs);
            addMeasurement(measurements, "pipeline_filter_group_sort", started, beforeHeap, usedHeap(), pipelined);
            long pipelineRows = pipelined.path("output_rows").asLong(-1);
            boolean pipelineSorted = isSortedCsv(ROOT.resolve(pipelined.path("output_file").asText()).normalize(),
                "score_sum", "numeric", "desc");
            result.put("pipeline_rows_actual", pipelineRows);
            result.put("pipeline_sort_correct", pipelineSorted);
            result.put("pipeline_correct", pipelineRows == 10 && pipelineSorted);
            rememberOutput(generatedOutputs, pipelined);
            } else {
                result.put("pipeline_skipped", true);
                result.put("pipeline_skip_reason", "입력 셀 수가 pipeline_dataset의 5,000,000셀 제한을 초과함");
            }

            ObjectNode readArgs = JSON.createObjectNode().put("file", filename).put("offset", 0).put("limit", 10);
            beforeHeap = usedHeap();
            started = System.nanoTime();
            ObjectNode read = readDatasetChunk(readArgs);
            addMeasurement(measurements, "read_first_10", started, beforeHeap, usedHeap(), read);
            result.put("read_first_10_correct", read.path("returned").asInt(-1) == 10);
            result.set("measurements", measurements);
            boolean allCorrect = result.path("analyze_correct").asBoolean()
                && result.path("filter_correct").asBoolean()
                && result.path("group_count_correct").asBoolean()
                && result.path("sort_correct").asBoolean()
                && (!pipelineEligible || result.path("pipeline_correct").asBoolean())
                && result.path("read_first_10_correct").asBoolean();
            result.put("all_checks_passed", allCorrect);
            result.put("jvm_heap_used_before_bytes", benchmarkHeapBefore);
            result.put("jvm_heap_used_after_bytes", usedHeap());
            result.put("jvm_heap_pool_peak_sum_bytes", heapPoolPeakSum());
            result.put("jvm_heap_pool_peak_sum_delta_bytes", Math.max(0L, heapPoolPeakSum() - benchmarkPeakBefore));
            heapSampling.set(false);
            heapSampler.interrupt();
            try {
                heapSampler.join(1000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("힙 메모리 샘플러 종료가 중단됐습니다.", interrupted);
            }
            result.put("jvm_sampled_peak_heap_used_bytes", sampledPeakHeap.get());
            result.put("jvm_sampled_peak_heap_delta_bytes", Math.max(0L, sampledPeakHeap.get() - benchmarkHeapBefore));
            result.put("heap_sampling_interval_ms", 5);
            result.put("heap_note", "jvm_sampled_peak_heap_used_bytes는 벤치마크 전체 실행 중 5ms 간격으로 샘플링한 used heap의 최대값입니다. 짧은 순간 피크는 샘플 사이에 발생하면 놓칠 수 있습니다. jvm_heap_pool_peak_sum_bytes는 각 JVM 힙 메모리 풀의 peak high-water mark 합계이며 동시에 관측된 프로세스 전체 최대치가 아닙니다.");
            return result;
        } finally {
            heapSampling.set(false);
            heapSampler.interrupt();
            for (Path output : generatedOutputs) {
                try { Files.deleteIfExists(output); } catch (IOException ignored) { }
            }
            Files.deleteIfExists(input);
        }
    }

private static void addMeasurement(ArrayNode measurements, String name, long started,
                                        long heapBefore, long heapAfter, ObjectNode operationResult) {
        ObjectNode item = measurements.addObject();
        item.put("operation", name);
        item.put("elapsed_ms", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        item.put("heap_used_delta_bytes", heapAfter - heapBefore);
        if (operationResult.has("output_rows")) item.set("output_rows", operationResult.get("output_rows"));
        if (operationResult.has("rows_kept")) item.set("rows_kept", operationResult.get("rows_kept"));
        if (operationResult.has("rows_sorted")) item.set("rows_sorted", operationResult.get("rows_sorted"));
        if (operationResult.has("rows")) item.set("rows", operationResult.get("rows"));
    }

private static void rememberOutput(List<Path> outputs, ObjectNode operationResult) {
        String name = operationResult.path("output_file").asText("");
        if (name.isBlank()) return;
        String filename = name.substring(name.lastIndexOf('/') + 1);
        if (!filename.contains("\\") && !filename.equals(".") && !filename.equals("..")) {
            outputs.add(OUTPUT.resolve(filename).normalize());
        }
    }
}
