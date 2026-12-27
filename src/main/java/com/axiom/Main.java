package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/** Axiom Engine tool implementations exposed through the official MCP Java SDK. */
public final class Main {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_TRACKED_TASKS = 100;
    private static final long TASK_RESULT_TTL_MS = TimeUnit.MINUTES.toMillis(30);
    private static final long ASSIST_WAIT_MS = 3_000;
    private static final long MAX_CSV_BYTES = 25L * 1024 * 1024;
    private static final int MAX_CSV_COLUMNS = 256;
    private static final Semaphore IN_MEMORY_SORT_PERMIT = new Semaphore(1);
    // Caps concurrent external sorts so open files and chunk memory stay bounded; waiting requests are fair (FIFO).
    private static final Semaphore EXTERNAL_SORT_PERMIT = new Semaphore(ExternalSortSupport.EXTERNAL_SORT_PERMITS, true);
    private static final ThreadPoolExecutor JOBS = new ThreadPoolExecutor(
        2, 2, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32),
        task -> {
            Thread thread = new Thread(task, "axiom-job");
            thread.setDaemon(true);
            return thread;
        }, new ThreadPoolExecutor.AbortPolicy());
    private static final Map<String, Future<JsonNode>> TASKS = new ConcurrentHashMap<>();
    private static final Map<String, Long> TASK_COMPLETED_AT = new ConcurrentHashMap<>();
    private static final int CSV_PAGE_INDEX_STRIDE = 256;
    private static final int MAX_CSV_PAGE_INDEXES = 32;
    private static final Map<String, CsvPageIndex> CSV_PAGE_INDEXES = new ConcurrentHashMap<>();
    private static final Path ROOT = Paths.get("").toAbsolutePath().normalize();
    private static final Path INPUT = ROOT.resolve("data/input").normalize();
    private static final Path OUTPUT = ROOT.resolve("data/output").normalize();

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && "--sandbox-worker".equals(args[0])) {
            SandboxWorker.main(new String[0]);
            return;
        }
        if (args.length > 0 && "--http".equals(args[0])) {
            McpSdkRuntime.runHttp();
            return;
        }
        McpSdkRuntime.runStdio();
    }

    static ObjectNode toolsList() {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode tools = root.putArray("tools");
        addTool(tools, "calculate", "기본 수학 연산", schema("operation", "string", "a", "number", "b", "number"));
        addTool(tools, "matrix_operation", "행렬 곱셈", schema("matrix_a", "array", "matrix_b", "array"));
        addTool(tools, "upload_dataset", "CSV 텍스트를 서버 입력 폴더에 업로드", schema("file", "string", "content", "string"));
        addTool(tools, "import_dataset_from_url", "공개 GitHub Raw URL에서 CSV를 서버로 직접 가져오기 (최대 25 MiB)", schema("file", "string", "url", "string"));
        addTool(tools, "delete_dataset", "서버 입력 폴더의 CSV 파일 삭제", schema("file", "string"));
        addTool(tools, "delete_output_dataset", "data/output 폴더의 처리 결과 CSV 파일 삭제", schema("file", "string"));
        addTool(tools, "inspect_output_storage", "로컬 출력 폴더와 Tigris 출력 객체의 파일 수·총용량·파일별 수정 시각을 읽기 전용으로 조회", schema());
        addTool(tools, "preview_output_cleanup", "기본 30일 기준으로 Tigris 원본 수정 시각상 오래된 출력 파일과 회수 가능 용량을 미리 조회. older_than_days로 기준 변경 가능 (읽기 전용, 실제 삭제 없음)", cleanupPreviewSchema());
        addTool(tools, "analyze_dataset", "CSV 데이터 요약 통계", schema("file", "string"));
        addTool(tools, "benchmark_dataset", "서버 내부 합성 CSV 성능·정확성 검증 (5/20/25 MiB, wide_columns로 최대 256열)", benchmarkSchema());
        addTool(tools, "group_dataset", "CSV 그룹 집계. response_format=compact은 columns와 배열형 rows로 반환하며 decimal_places로 숫자 결과를 반올림합니다. include_profile=true로 요청하면 파일 읽기, CSV 파싱, 행 처리, 숫자 변환, 집계, 결과 구성, 파일 쓰기 시간을 profile_ms로 반환합니다. 기본값 false.", groupSchema());
        addTool(tools, "read_dataset_chunk", "입력 CSV 또는 data/output의 처리 결과 CSV를 지정한 구간만 페이지 단위로 읽기", schema("file", "string", "offset", "integer", "limit", "integer"));
        addTool(tools, "sort_dataset", "CSV를 지정한 열 기준으로 정렬해 새 파일로 저장. sort_chunk_memory_budget_bytes로 외부 정렬 청크 예산(1~32MiB)을 선택할 수 있습니다.", sortSchema());
        addTool(tools, "filter_dataset", "CSV 행 필터링. file 필수, conditions(최대 20개), condition_logic(and/or), include_preview, preview_limit, response_format(json/csv)를 지원합니다. 조건 value는 문자열입니다.", filterSchema());
        addTool(tools, "pipeline_dataset", "CSV 필터 → 그룹 집계 → 정렬을 한 번에 수행하고 최종 결과만 저장. 그룹 집계 파이프라인은 include_profile=true일 때 profile_ms에 파일 읽기, CSV 파싱, 행 처리, 숫자 변환, 집계, 결과 구성, 정렬, 파일 쓰기 시간을 반환합니다. 기본값 false.", pipelineSchema());
        addTool(tools, "transform_file", "CSV 열 선택·제거·이름 변경 후 새 파일 생성", transformSchema());
        addTool(tools, "add_column_dataset", "기존 숫자 열에 상수를 더하거나 빼거나 곱하거나 나눠 새 열을 생성", schema("file", "string", "new_column", "string", "source_column", "string", "operation", "string", "value", "number"));
        addTool(tools, "routine_suggest", "사용 기록에서 자주 쓰는 앱·시간대를 찾아 루틴 후보 최대 3개 제안. 입력을 저장하지 않음", EveAssist.routineSchema());
        addTool(tools, "memory_tidy", "같은 주제에서 내용이 겹치는 기억을 찾아 정리안 최대 5개 제안. 입력을 저장하지 않음", EveAssist.memorySchema());
        addTool(tools, "execute_code", "별도 인증 Sandbox Worker에서 격리 Java 코드 실행 (기본 비활성화)", schema("language", "string", "code", "string", "timeout_seconds", "integer"));
        ObjectNode batchSchema = JSON.createObjectNode();
        batchSchema.put("type", "object");
        ObjectNode batchProps = batchSchema.putObject("properties");
        batchProps.putObject("tool_name").put("type", "string").put("description", "실행할 도구 이름");
        batchProps.putObject("arguments").put("type", "object").put("description", "실행할 도구의 인자");
        ArrayNode batchRequired = batchSchema.putArray("required");
        batchRequired.add("tool_name");
        batchRequired.add("arguments");
        batchSchema.put("additionalProperties", false);
        addTool(tools, "submit_batch", "지원 도구를 백그라운드에서 비동기 실행", batchSchema);
        addTool(tools, "get_task_status", "작업 상태 조회", schema("task_id", "string"));
        addTool(tools, "get_task_result", "작업 결과 조회 (회수 확인 전까지 재조회 가능)", schema("task_id", "string"));
        addTool(tools, "acknowledge_task", "결과를 회수한 작업 기록 삭제", schema("task_id", "string"));
        addTool(tools, "cancel_task", "백그라운드 작업 취소 요청. 이미 완료된 작업은 already_completed 상태를 반환", schema("task_id", "string"));
        return root;
    }

    private static ObjectNode schema(String... pairs) {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode props = s.putObject("properties");
        for (int i = 0; i < pairs.length; i += 2) props.putObject(pairs[i]).put("type", pairs[i + 1]);
        ArrayNode req = s.putArray("required");
        for (int i = 0; i < pairs.length; i += 2) req.add(pairs[i]);
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode cleanupPreviewSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode properties = s.putObject("properties");
        properties.putObject("older_than_days").put("type", "integer")
            .put("minimum", 1).put("maximum", 3650).put("default", 30)
            .put("description", "생략하면 30일을 사용합니다. 지정하면 해당 일수보다 오래된 Tigris 출력 객체만 삭제 후보로 표시합니다. 실제 삭제는 하지 않습니다.");
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode benchmarkSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("size_mib").put("type", "integer")
            .set("enum", JSON.valueToTree(List.of(5, 20, 25)));
        p.putObject("wide_columns").put("type", "integer").put("minimum", 0).put("maximum", 252)
            .put("description", "추가 열 수. 기본 0, 최대 252 (기본 4열 포함 총 256열).");
        p.putObject("sort_chunk_memory_budget_bytes").put("type", "integer").put("minimum", 1048576).put("maximum", 33554432)
            .put("description", "외부 정렬 청크 메모리 예산(바이트). 기본 8MiB, 실험 범위 1~32MiB.");
        p.putObject("retain_sort_output").put("type", "boolean")
            .put("description", "true이면 정렬 결과 CSV를 data/output에 보존하고 sort_output_file 경로를 반환합니다. 기본 false.");
        s.putArray("required").add("size_mib");
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode sortSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        p.putObject("column").put("type", "string");
        p.putObject("sort_type").put("type", "string").set("enum", JSON.valueToTree(List.of("text", "numeric")));
        p.putObject("order").put("type", "string").set("enum", JSON.valueToTree(List.of("asc", "desc")));
        p.putObject("sort_chunk_memory_budget_bytes").put("type", "integer").put("minimum", 1048576).put("maximum", 33554432);
        s.putArray("required").add("file").add("column").add("sort_type").add("order");
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode groupSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode props = s.putObject("properties");
        props.putObject("file").put("type", "string");
        props.putObject("group_column").put("type", "string");
        props.putObject("numeric_column").put("type", "string");
        props.putObject("operation").put("type", "string");
        ObjectNode aggregations = props.putObject("aggregations");
        aggregations.put("type", "array");
        aggregations.put("minItems", 1);
        aggregations.put("maxItems", 10);
        ObjectNode item = aggregations.putObject("items");
        item.put("type", "object");
        ObjectNode itemProps = item.putObject("properties");
        itemProps.putObject("operation").put("type", "string");
        itemProps.putObject("numeric_column").put("type", "string");
        ArrayNode itemRequired = item.putArray("required");
        itemRequired.add("operation");
        item.put("additionalProperties", false);
        props.putObject("response_format").put("type", "string")
            .set("enum", JSON.valueToTree(List.of("json", "compact")));
        props.putObject("decimal_places").put("type", "integer").put("minimum", 0).put("maximum", 12);
        props.putObject("include_profile").put("type", "boolean").put("default", false);
        ArrayNode required = s.putArray("required");
        required.add("file");
        required.add("group_column");
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode filterSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        p.putObject("column").put("type", "string");
        p.putObject("operator").put("type", "string");
        p.putObject("value").put("type", "string");
        ObjectNode conditions = p.putObject("conditions");
        conditions.put("type", "array");
        conditions.put("minItems", 1);
        conditions.put("maxItems", 20);
        ObjectNode item = conditions.putObject("items");
        item.put("type", "object");
        ObjectNode ip = item.putObject("properties");
        ip.putObject("column").put("type", "string");
        ip.putObject("operator").put("type", "string");
        ip.putObject("value").put("type", "string");
        ArrayNode ir = item.putArray("required");
        ir.add("column"); ir.add("operator"); ir.add("value");
        item.put("additionalProperties", false);
        p.putObject("condition_logic").put("type", "string").set("enum", JSON.valueToTree(List.of("and", "or")));
        p.putObject("include_preview").put("type", "boolean");
        p.putObject("preview_limit").put("type", "integer").put("minimum", 0).put("maximum", 20);
        p.putObject("response_format").put("type", "string").set("enum", JSON.valueToTree(List.of("json", "csv")));
        ArrayNode required = s.putArray("required");
        required.add("file");
        s.put("additionalProperties", false);
        return s;
    }

    private static void addTool(ArrayNode arr, String name, String desc, ObjectNode schema) {
        ObjectNode t = arr.addObject();
        t.put("name", name);
        t.put("description", desc);
        t.set("inputSchema", schema);
    }

    private static JsonNode callTool(String name, JsonNode a) throws Exception {
        JsonNode result;
        switch (name) {
            case "calculate" -> result = calculate(a);
            case "matrix_operation" -> result = matrix(a);
            case "upload_dataset" -> result = uploadDataset(a);
            case "import_dataset_from_url" -> result = importDatasetFromUrl(a);
            case "delete_dataset" -> result = deleteDataset(a);
            case "delete_output_dataset" -> result = deleteOutputDataset(a);
            case "inspect_output_storage" -> result = R2StorageSync.inspectOutputStorage(OUTPUT);
            case "preview_output_cleanup" -> result = R2StorageSync.previewOutputCleanup(OUTPUT, a.has("older_than_days") ? requiredInt(a, "older_than_days") : 30);
            case "analyze_dataset" -> result = analyze(a);
            case "benchmark_dataset" -> result = benchmarkDataset(a);
            case "group_dataset" -> result = groupDataset(a);
            case "read_dataset_chunk" -> result = readDatasetChunk(a);
            case "sort_dataset" -> result = sortDataset(a);
            case "filter_dataset" -> result = filter(a);
            case "pipeline_dataset" -> result = pipelineDataset(a);
            case "transform_file" -> result = transform(a);
            case "add_column_dataset" -> result = addColumnDataset(a);
            case "routine_suggest" -> result = EveAssist.routineSuggest(a);
            case "memory_tidy" -> result = EveAssist.memoryTidy(a);
            case "execute_code" -> result = executeCode(a);
            case "submit_batch" -> {
                result = submit(a);
                awaitAssistTask(a.path("tool_name").asText(), result.path("task_id").asText());
            }
            case "get_task_status" -> result = taskStatus(a);
            case "get_task_result" -> result = taskResult(a);
            case "acknowledge_task" -> result = acknowledge(a);
            case "cancel_task" -> result = cancel(a);
            default -> throw new IllegalArgumentException("Unknown tool: " + name);
        }
        if (Set.of("upload_dataset", "import_dataset_from_url", "delete_dataset", "delete_output_dataset", "benchmark_dataset", "analyze_dataset", "group_dataset",
                "sort_dataset", "filter_dataset", "pipeline_dataset", "transform_file", "add_column_dataset").contains(name)) {
            R2StorageSync.persistToolResult(name, result, INPUT, OUTPUT);
        }
        ObjectNode wrapped = JSON.createObjectNode();
        ArrayNode content = wrapped.putArray("content");
        ObjectNode item = content.addObject();
        item.put("type", "text");
        item.put("text", result.has("__mcp_text") ? result.path("__mcp_text").asText() : JSON.writeValueAsString(result));
        wrapped.put("isError", false);
        return wrapped;
    }




    static String callToolText(String name, Map<String, Object> arguments) throws Exception {
        JsonNode wrapped = callTool(name, JSON.valueToTree(arguments));
        JsonNode content = wrapped.path("content");
        if (!content.isArray() || content.isEmpty()) {
            return JSON.writeValueAsString(wrapped);
        }
        return content.get(0).path("text").asText(JSON.writeValueAsString(wrapped));
    }

    private static ObjectNode benchmarkDataset(JsonNode a) throws IOException {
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

    private static boolean isSortedCsv(Path file, String column, String sortType, String order) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8); CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            int index = headers.indexOf(column);
            if (index < 0) return false;
            String previous = null;
            for (CSVRecord record : parser) {
                checkCancellation();
                String current = index < record.size() ? record.get(index) : "";
                if ("numeric".equals(sortType)) parseFiniteSortNumber(current);
                if (previous != null && compareSortValues(previous, current, sortType, order) > 0) return false;
                previous = current;
            }
            return true;
        } catch (IllegalArgumentException e) { return false; }
    }

    private static boolean isStableNumericCsv(Path file, String keyColumn, String sequenceColumn,
                                               String order) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            int keyIndex = headers.indexOf(keyColumn);
            int sequenceIndex = headers.indexOf(sequenceColumn);
            if (keyIndex < 0 || sequenceIndex < 0) return false;
            Double previousKey = null;
            long previousSequence = Long.MIN_VALUE;
            for (CSVRecord record : parser) {
                checkCancellation();
                if (keyIndex >= record.size() || sequenceIndex >= record.size()) return false;
                double key = parseFiniteSortNumber(record.get(keyIndex));
                long sequence = Long.parseLong(record.get(sequenceIndex));
                if (previousKey != null && Double.compare(previousKey, key) == 0
                    && sequence < previousSequence) return false;
                previousKey = key;
                previousSequence = sequence;
            }
            return true;
        } catch (IllegalArgumentException e) { return false; }
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    private static long heapPoolPeakSum() {
        long peak = 0;
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == MemoryType.HEAP && pool.getPeakUsage() != null) {
                peak += Math.max(0L, pool.getPeakUsage().getUsed());
            }
        }
        return peak;
    }

    static long inMemorySortBudgetBytes() {
        Runtime runtime = Runtime.getRuntime();
        return calculateInMemorySortBudgetBytes(runtime.maxMemory(), usedHeap());
    }

    static long calculateInMemorySortBudgetBytes(long maxHeap, long usedHeapBytes) {
        if (maxHeap <= 0 || usedHeapBytes < 0) return 0;
        long available = Math.max(0L, maxHeap - Math.min(maxHeap, usedHeapBytes));
        long reserve = Math.max(32L * 1024 * 1024, maxHeap / 3);
        long safeAvailable = Math.max(0L, available - reserve);
        return Math.min(maxHeap / 4, safeAvailable);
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

    private static ObjectNode executeCode(JsonNode a) throws Exception {
        if (!"true".equalsIgnoreCase(System.getenv("AXIOM_SANDBOX_ENABLED"))) {
            throw new UnsupportedOperationException("코드 실행은 기본 비활성화 상태입니다. 별도 Sandbox Worker를 구성하고 AXIOM_SANDBOX_ENABLED=true로 명시적으로 활성화하세요.");
        }
        String language = requiredText(a, "language");
        if (!"java".equalsIgnoreCase(language)) throw new IllegalArgumentException("현재 지원 언어는 java뿐입니다.");
        String code = requiredText(a, "code");
        if (code.getBytes(StandardCharsets.UTF_8).length > 65536) throw new IllegalArgumentException("코드는 UTF-8 기준 64 KiB 이하만 허용됩니다.");
        int timeout = a.path("timeout_seconds").asInt(10);
        if (timeout < 1 || timeout > 30) throw new IllegalArgumentException("timeout_seconds는 1~30 사이여야 합니다.");

        String workerUrl = System.getenv("AXIOM_SANDBOX_WORKER_URL");
        String workerToken = System.getenv("AXIOM_SANDBOX_WORKER_TOKEN");
        if (workerUrl == null || workerUrl.isBlank() || workerToken == null || workerToken.length() < 32) {
            throw new IllegalStateException("Sandbox Worker URL과 32자 이상의 인증 토큰을 설정해야 합니다.");
        }
        java.net.URI endpoint;
        try {
            endpoint = java.net.URI.create(workerUrl).resolve("/execute");
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Sandbox Worker URL이 유효하지 않습니다.", e);
        }
        String scheme = endpoint.getScheme();
        boolean localHttp = "http".equalsIgnoreCase(scheme)
            && ("localhost".equalsIgnoreCase(endpoint.getHost()) || "127.0.0.1".equals(endpoint.getHost()));
        if (!"https".equalsIgnoreCase(scheme) && !localHttp) {
            throw new IllegalArgumentException("Sandbox Worker는 HTTPS 주소여야 합니다. 로컬 테스트만 HTTP를 허용합니다.");
        }
        ObjectNode payload = JSON.createObjectNode();
        payload.put("language", language);
        payload.put("code", code);
        payload.put("timeout_seconds", timeout);
        return sendSandboxRequest(endpoint, workerToken, payload, timeout);
    }

    static ObjectNode sendSandboxRequest(java.net.URI endpoint, String workerToken, ObjectNode payload, int timeout) throws Exception {
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(endpoint)
            .timeout(java.time.Duration.ofSeconds(timeout + 8L))
            .header("Authorization", "Bearer " + workerToken)
            .header("Content-Type", "application/json")
            .POST(java.net.http.HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(payload)))
            .build();
        java.net.http.HttpClient client = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(3)).build();
        java.net.http.HttpResponse<InputStream> response;
        try {
            response = client.send(request, java.net.http.HttpResponse.BodyHandlers.ofInputStream());
        } catch (java.net.http.HttpTimeoutException e) {
            throw new IllegalStateException("Sandbox Worker 요청 시간이 초과되었습니다.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Sandbox Worker 요청이 취소되었습니다.");
        } catch (IOException e) {
            throw new IllegalStateException("Sandbox Worker에 연결할 수 없습니다.", e);
        }
        try (InputStream body = response.body()) {
            byte[] bytes = body.readNBytes(1_048_577);
            if (bytes.length > 1_048_576) throw new IllegalStateException("Sandbox Worker 응답이 허용 크기를 초과했습니다.");
            if (response.statusCode() != 200) throw new IllegalStateException("Sandbox Worker 오류 (HTTP " + response.statusCode() + ").");
            JsonNode result = JSON.readTree(bytes);
            if (result == null || !result.isObject()) throw new IllegalStateException("Sandbox Worker 응답 형식이 올바르지 않습니다.");
            return (ObjectNode) result;
        }
    }


    private static String readBoundedStream(InputStream input, int maxBytes) {
        try (input; ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int total = 0;
            boolean truncated = false;
            int count;
            while ((count = input.read(buffer)) != -1) {
                int allowed = Math.min(count, Math.max(0, maxBytes - total));
                if (allowed > 0) output.write(buffer, 0, allowed);
                total += allowed;
                if (allowed < count) truncated = true;
            }
            String value = output.toString(StandardCharsets.UTF_8);
            return truncated ? value + "\n[output truncated]" : value;
        } catch (IOException e) {
            return "[output read error: " + e.getMessage() + "]";
        }
    }

    private static String readBoundedText(Path file, int maxBytes) throws IOException {
        if (!Files.exists(file)) return "";
        try (InputStream input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(maxBytes);
            String value = new String(bytes, StandardCharsets.UTF_8);
            return Files.size(file) > maxBytes ? value + "\\n[output truncated]" : value;
        }
    }

    private static void checkCancellation() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("작업이 취소되었습니다.");
        }
    }

    private static ObjectNode calculate(JsonNode a) {
        String op = requiredText(a, "operation");
        double x = requiredDouble(a, "a"), y = requiredDouble(a, "b");
        double v = switch (op) {
            case "add" -> x + y;
            case "subtract" -> x - y;
            case "multiply" -> x * y;
            case "divide" -> { if (y == 0) throw new IllegalArgumentException("0으로 나눌 수 없습니다."); yield x / y; }
            case "power" -> Math.pow(x, y);
            case "modulo" -> x % y;
            default -> throw new IllegalArgumentException("지원하지 않는 연산: " + op);
        };
        if (!Double.isFinite(v)) throw new IllegalArgumentException("결과가 유한한 숫자가 아닙니다.");
        ObjectNode r = JSON.createObjectNode();
        r.put("success", true);
        r.put("result", v);
        return r;
    }

    private static ObjectNode matrix(JsonNode a) {
        double[][] x = readMatrix(a.path("matrix_a")), y = readMatrix(a.path("matrix_b"));
        if (x.length == 0 || y.length == 0 || x[0].length != y.length)
            throw new IllegalArgumentException("행렬 크기가 맞지 않습니다.");
        int m = x.length, n = y[0].length, k = y.length;
        for (double[] row : x) if (row.length != k) throw new IllegalArgumentException("첫 번째 행렬이 불규칙합니다.");
        for (double[] row : y) if (row.length != n) throw new IllegalArgumentException("두 번째 행렬이 불규칙합니다.");
        ArrayNode rows = JSON.createArrayNode();
        for (int i = 0; i < m; i++) {
            checkCancellation();
            ArrayNode row = rows.addArray();
            for (int j = 0; j < n; j++) {
                double s = 0;
                for (int q = 0; q < k; q++) {
                    if ((q & 1023) == 0) checkCancellation();
                    s += x[i][q] * y[q][j];
                }
                if (!Double.isFinite(s)) throw new IllegalArgumentException("행렬 계산 결과가 유효한 숫자 범위를 벗어났습니다.");
                row.add(s);
            }
        }
        ObjectNode r = JSON.createObjectNode();
        r.put("success", true);
        r.set("result", rows);
        return r;
    }

    private static double[][] readMatrix(JsonNode n) {
        if (!n.isArray() || n.isEmpty() || n.size() > 128)
            throw new IllegalArgumentException("행렬은 1~128개 행으로 제한됩니다.");
        double[][] m = new double[n.size()][];
        for (int i = 0; i < n.size(); i++) {
            JsonNode row = n.get(i);
            if (!row.isArray()) throw new IllegalArgumentException("행은 배열이어야 합니다.");
            if (row.isEmpty() || row.size() > 128 || (long) n.size() * row.size() > 16_384)
                throw new IllegalArgumentException("행렬은 최대 128x128 크기로 제한됩니다.");
            m[i] = new double[row.size()];
            for (int j = 0; j < row.size(); j++) {
                if (!row.get(j).isNumber() || !Double.isFinite(row.get(j).asDouble()))
                    throw new IllegalArgumentException("행렬 원소는 유한한 숫자여야 합니다.");
                m[i][j] = row.get(j).asDouble();
            }
        }
        return m;
    }

    private static ObjectNode importDatasetFromUrl(JsonNode a) throws IOException {
        String name = requiredText(a, "file");
        String rawUrl = requiredText(a, "url");
        if (!name.toLowerCase(Locale.ROOT).endsWith(".csv") || name.contains("/") || name.contains("\\")
                || name.equals(".") || name.equals("..")) {
            throw new IllegalArgumentException("파일명은 경로 없는 .csv 파일명이어야 합니다.");
        }
        java.net.URI uri;
        try {
            uri = java.net.URI.create(rawUrl);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("유효하지 않은 URL입니다.", e);
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())
                || !"raw.githubusercontent.com".equalsIgnoreCase(uri.getHost())
                || uri.getUserInfo() != null || uri.getPort() != -1
                || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("보안을 위해 https://raw.githubusercontent.com/ 의 공개 파일 URL만 허용합니다.");
        }

        java.net.http.HttpClient client = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(10))
            .followRedirects(java.net.http.HttpClient.Redirect.NEVER)
            .build();
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(uri)
            .timeout(java.time.Duration.ofSeconds(60))
            .header("Accept", "text/csv, text/plain, application/octet-stream")
            .GET().build();
        java.net.http.HttpResponse<java.io.InputStream> response;
        try {
            response = client.send(request, java.net.http.HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("GitHub 파일 다운로드가 중단되었습니다.");
        }
        try (InputStream body = response.body()) {
            if (response.statusCode() != 200) {
                throw new IOException("GitHub Raw 다운로드 실패: HTTP " + response.statusCode()
                    + " (리디렉션은 허용되지 않습니다.)");
            }
            long declared = response.headers().firstValueAsLong("Content-Length").orElse(-1L);
            if (declared > MAX_CSV_BYTES) {
                throw new IllegalArgumentException("CSV 파일은 25 MiB 이하여야 합니다.");
            }
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(
                declared > 0 ? (int) Math.min(declared, MAX_CSV_BYTES) : 8192);
            byte[] buffer = new byte[8192];
            int count;
            while ((count = body.read(buffer)) != -1) {
                if (bytes.size() + count > MAX_CSV_BYTES) {
                    throw new IllegalArgumentException("CSV 파일은 25 MiB 이하여야 합니다.");
                }
                bytes.write(buffer, 0, count);
            }
            if (bytes.size() == 0) throw new IllegalArgumentException("다운로드한 파일이 비어 있습니다.");
            String content;
            try {
                content = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .decode(java.nio.ByteBuffer.wrap(bytes.toByteArray())).toString();
            } catch (java.nio.charset.CharacterCodingException e) {
                throw new IllegalArgumentException("CSV는 UTF-8 인코딩이어야 합니다.", e);
            }
            ObjectNode uploadArgs = JSON.createObjectNode().put("file", name).put("content", content);
            ObjectNode result = uploadDataset(uploadArgs);
            result.put("source_url", uri.toString());
            result.put("source", "github_raw");
            return result;
        }
    }

    private static ObjectNode uploadDataset(JsonNode a) throws IOException {
        String name = requiredText(a, "file");
        if (!name.toLowerCase(Locale.ROOT).endsWith(".csv")) {
            throw new IllegalArgumentException("업로드 파일명은 .csv 확장자를 사용해야 합니다.");
        }
        if (name.contains("/") || name.contains("\\") || name.equals(".") || name.equals("..")) {
            throw new IllegalArgumentException("파일명만 지정할 수 있습니다.");
        }
        String content = requiredText(a, "content");
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > MAX_CSV_BYTES) {
            throw new IllegalArgumentException("CSV 내용은 비어 있지 않아야 하며 25 MiB 이하여야 합니다.");
        }
        Files.createDirectories(INPUT);
        Path target = INPUT.resolve(name).normalize();
        if (!target.startsWith(INPUT) || Files.isSymbolicLink(target)) {
            throw new IllegalArgumentException("잘못된 파일명 또는 심볼릭 링크입니다.");
        }
        try {
            Files.write(target, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (FileAlreadyExistsException e) {
            throw new IllegalArgumentException("같은 이름의 파일이 이미 있습니다. 다른 파일명을 사용하세요.");
        }
        try {
            long rows;
            List<String> headers;
            CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
            try (Reader reader = Files.newBufferedReader(target, StandardCharsets.UTF_8);
                 CSVParser parser = format.parse(reader)) {
                headers = parser.getHeaderNames();
                validateCsvHeaders(headers);
                rows = 0;
                for (CSVRecord record : parser) {
                    if (record.size() != headers.size()) {
                        throw new IllegalArgumentException("CSV 각 행의 열 수가 헤더와 일치하지 않습니다.");
                    }
                    rows++;
                }
            }
            ObjectNode result = JSON.createObjectNode();
            result.put("success", true);
            result.put("file", name);
            result.put("bytes", bytes.length);
            result.put("rows", rows);
            result.set("columns", JSON.valueToTree(headers));
            return result;
        } catch (Exception e) {
            Files.deleteIfExists(target);
            throw e;
        }
    }

    private static ObjectNode deleteDataset(JsonNode a) throws IOException {
        Path file = inputFile(requiredText(a, "file"));
        Files.delete(file);
        return JSON.createObjectNode().put("success", true).put("deleted", file.getFileName().toString());
    }

    private static ObjectNode deleteOutputDataset(JsonNode a) throws IOException {
        String requested = requiredText(a, "file");
        if (!requested.startsWith("data/output/")) {
            throw new IllegalArgumentException("출력 파일은 data/output/ 경로로 지정해야 합니다.");
        }
        Path file = readableDatasetFile(requested);
        Files.delete(file);
        return JSON.createObjectNode().put("success", true)
            .put("deleted", "data/output/" + file.getFileName());
    }

    private static boolean mayBeNumeric(String value) {
        if (value == null || value.isEmpty()) return false;
        char first = value.charAt(0);
        return (first >= '0' && first <= '9') || first == '+' || first == '-' || first == '.';
    }

    private static ObjectNode analyze(JsonNode a) throws IOException {
        Path f = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(f);
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(f, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> cols = parser.getHeaderNames();
            validateCsvHeaders(cols);
            double[] sum = new double[cols.size()], min = new double[cols.size()], max = new double[cols.size()];
            long[] count = new long[cols.size()];
            Arrays.fill(min, Double.POSITIVE_INFINITY);
            Arrays.fill(max, Double.NEGATIVE_INFINITY);
            long rows = 0;
            for (CSVRecord record : parser) {
                checkCancellation();
                rows++;
                for (int i = 0; i < Math.min(record.size(), cols.size()); i++) {
                    String raw = record.get(i).trim();
                    if (!mayBeNumeric(raw)) continue;
                    try {
                        double v = Double.parseDouble(raw);
                        if (!Double.isFinite(v)) continue;
                        sum[i] += v;
                        min[i] = Math.min(min[i], v);
                        max[i] = Math.max(max[i], v);
                        count[i]++;
                    } catch (NumberFormatException ignored) { }
                }
            }
            ArrayNode stats = JSON.createArrayNode();
            Path output = outputFile("analysis-" + UUID.randomUUID() + ".csv");
            try (Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
                printer.printRecord("column", "count", "mean", "min", "max");
                for (int i = 0; i < cols.size(); i++) if (count[i] > 0) {
                    ObjectNode stat = stats.addObject();
                    stat.put("column", cols.get(i));
                    stat.put("count", count[i]);
                    stat.put("mean", sum[i] / count[i]);
                    stat.put("min", min[i]);
                    stat.put("max", max[i]);
                    printer.printRecord(cols.get(i), count[i], sum[i] / count[i], min[i], max[i]);
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(output);
                throw e;
            }
            ObjectNode r = JSON.createObjectNode();
            r.put("success", true);
            r.put("rows", rows);
            r.set("numeric_columns", stats);
            r.put("output_file", ROOT.relativize(output).toString());
            r.put("output_rows", stats.size());
            r.set("output_columns", JSON.valueToTree(List.of("column", "count", "mean", "min", "max")));
            return r;
        }
    }

    private static ObjectNode groupDataset(JsonNode a) throws IOException {
        long executionStarted = System.nanoTime();
        Path file = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(file);
        String groupColumn = requiredText(a, "group_column");
        boolean multi = a.path("aggregations").isArray();
        String responseFormat = a.path("response_format").asText("json").trim().toLowerCase(Locale.ROOT);
        if (!Set.of("json", "compact").contains(responseFormat)) {
            throw new IllegalArgumentException("response_format은 json 또는 compact여야 합니다.");
        }
        boolean hasDecimalPlaces = a.has("decimal_places");
        int decimalPlaces = hasDecimalPlaces ? a.path("decimal_places").asInt(-1) : -1;
        if (hasDecimalPlaces && (decimalPlaces < 0 || decimalPlaces > 12)) {
            throw new IllegalArgumentException("decimal_places는 0~12 범위의 정수여야 합니다.");
        }
        List<GroupAggregation> aggregations = new ArrayList<>();
        if (multi) {
            JsonNode requested = a.path("aggregations");
            if (requested.isEmpty() || requested.size() > 10) {
                throw new IllegalArgumentException("aggregations는 1~10개의 집계를 지정해야 합니다.");
            }
            for (JsonNode item : requested) {
                String operation = requiredText(item, "operation").toLowerCase(Locale.ROOT);
                String numericColumn = item.path("numeric_column").asText("").trim();
                if (!Set.of("count", "sum", "mean", "min", "max").contains(operation)) {
                    throw new IllegalArgumentException("지원 연산: count, sum, mean, min, max");
                }
                if (!"count".equals(operation) && numericColumn.isBlank()) {
                    throw new IllegalArgumentException("count 이외의 연산에는 numeric_column이 필요합니다.");
                }
                String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
                aggregations.add(new GroupAggregation(operation, numericColumn, outputName));
            }
        } else {
            String operation = requiredText(a, "operation").toLowerCase(Locale.ROOT);
            String numericColumn = a.path("numeric_column").asText("").trim();
            if (!Set.of("count", "sum", "mean", "min", "max").contains(operation)) {
                throw new IllegalArgumentException("지원 연산: count, sum, mean, min, max");
            }
            if (!"count".equals(operation) && numericColumn.isBlank()) {
                throw new IllegalArgumentException("count 이외의 연산에는 numeric_column이 필요합니다.");
            }
            aggregations.add(new GroupAggregation(operation, numericColumn, "value"));
        }
        Set<String> outputNames = new HashSet<>();
        for (GroupAggregation aggregation : aggregations) {
            if (!outputNames.add(aggregation.outputName)) {
                throw new IllegalArgumentException("중복된 집계 결과 열 이름입니다: " + aggregation.outputName);
            }
        }

        boolean includeProfile = a.path("include_profile").asBoolean(false);
        long scanStarted = includeProfile ? System.nanoTime() : 0L;
        double scanAndAggregateMs = 0.0;
        double resultMaterializationMs = 0.0;
        double outputWriteMs = 0.0;
        long responseBuildStarted = 0L;
        ScanPhaseMetrics scanMetrics = new ScanPhaseMetrics();
        try (ProfiledCsvReader parser = new ProfiledCsvReader(file, includeProfile)) {
            List<String> headers = parser.headers();
            validateCsvHeaders(headers);
            int groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);
            for (GroupAggregation aggregation : aggregations) {
                aggregation.valueIndex = aggregation.numericColumn.isBlank()
                    ? -1 : headers.indexOf(aggregation.numericColumn);
                if (!"count".equals(aggregation.operation) && aggregation.valueIndex < 0) {
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + aggregation.numericColumn);
                }
            }

            final int maxGroups = 1000;
            Map<String, GroupAccumulator> groups = new LinkedHashMap<>();
            long rows = 0;
            String[] record;
            while ((record = parser.nextRecord()) != null) {
                long rowStarted = includeProfile ? System.nanoTime() : 0L;
                long numericStartedTotal = scanMetrics.numericConversionNanos;
                long aggregationStartedTotal = scanMetrics.aggregationNanos;
                checkCancellation();
                rows++;
                String key = groupIndex < record.length ? record[groupIndex] : "";
                GroupAccumulator acc = groups.get(key);
                if (acc == null) {
                    if (groups.size() >= maxGroups) {
                        throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    }
                    acc = new GroupAccumulator();
                    groups.put(key, acc);
                }
                acc.rows++;
                for (GroupAggregation aggregation : aggregations) {
                    if (aggregation.valueIndex < 0 || aggregation.valueIndex >= record.length) continue;
                    try {
                        long numericStarted = includeProfile ? System.nanoTime() : 0L;
                        String numericText = record[aggregation.valueIndex];
                        if (numericText == null || numericText.isBlank()) continue;
                        double value = Double.parseDouble(numericText.trim());
                        if (includeProfile) scanMetrics.numericConversionNanos += System.nanoTime() - numericStarted;
                        if (Double.isFinite(value)) {
                            long aggregationStarted = includeProfile ? System.nanoTime() : 0L;
                            NumericAccumulator metric = acc.metrics.computeIfAbsent(
                                aggregation.outputName, ignored -> new NumericAccumulator(hasDecimalPlaces));
                            metric.add(value, hasDecimalPlaces);
                            if (includeProfile) scanMetrics.aggregationNanos += System.nanoTime() - aggregationStarted;
                        }
                    } catch (NumberFormatException ignored) { }
                }
                if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted
                    - (scanMetrics.numericConversionNanos - numericStartedTotal)
                    - (scanMetrics.aggregationNanos - aggregationStartedTotal));
            }

            if (includeProfile) {
                scanAndAggregateMs = (System.nanoTime() - scanStarted) / 1_000_000.0;
                scanMetrics.fileReadNanos = parser.readNanos();
                scanMetrics.csvParseNanos = Math.max(0L, System.nanoTime() - scanStarted
                    - scanMetrics.fileReadNanos - scanMetrics.rowProcessingNanos
                    - scanMetrics.numericConversionNanos - scanMetrics.aggregationNanos);
            }
            long materializationStarted = includeProfile ? System.nanoTime() : 0L;
            ArrayNode results = JSON.createArrayNode();
            List<String> outputColumns = new ArrayList<>();
            outputColumns.add(groupColumn);
            if (multi) {
                for (GroupAggregation aggregation : aggregations) outputColumns.add(aggregation.outputName);
            } else {
                outputColumns.add("value");
            }
            for (Map.Entry<String, GroupAccumulator> entry : groups.entrySet()) {
                GroupAccumulator acc = entry.getValue();
                boolean hasAnyNumericValues = aggregations.stream()
                    .filter(item -> !"count".equals(item.operation))
                    .anyMatch(item -> acc.metrics.containsKey(item.outputName)
                        && acc.metrics.get(item.outputName).count > 0);
                if (!multi && !"count".equals(aggregations.get(0).operation) && !hasAnyNumericValues) continue;
                ObjectNode item = results.addObject();
                item.put("group", entry.getKey());
                for (GroupAggregation aggregation : aggregations) {
                    if ("count".equals(aggregation.operation)) {
                        item.put(multi ? aggregation.outputName : "value", acc.rows);
                        continue;
                    }
                    NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                    if (metric == null || metric.count == 0) {
                        if (multi) item.putNull(aggregation.outputName);
                        continue;
                    }
                    double value = switch (aggregation.operation) {
                        case "sum" -> metric.sum;
                        case "mean" -> metric.sum / metric.count;
                        case "min" -> metric.min;
                        case "max" -> metric.max;
                        default -> throw new IllegalStateException("Unexpected operation");
                    };
                    if (!Double.isFinite(value)) {
                        throw new IllegalArgumentException("집계 결과가 유효한 숫자 범위를 벗어났습니다.");
                    }
                    if (decimalPlaces >= 0) {
                        value = roundedAggregate(metric, aggregation.operation, decimalPlaces);
                    }
                    item.put(multi ? aggregation.outputName : "value", value);
                    if (!multi) item.put("numeric_count", metric.count);
                }
            }

            if (includeProfile) resultMaterializationMs = (System.nanoTime() - materializationStarted) / 1_000_000.0;
            long outputWriteStarted = includeProfile ? System.nanoTime() : 0L;
            Path output = outputFile("grouped-" + UUID.randomUUID() + ".csv");
            try (Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
                printer.printRecord(outputColumns);
                for (JsonNode item : results) {
                    checkCancellation();
                    List<String> row = new ArrayList<>();
                    row.add(item.path("group").asText());
                    for (int i = 1; i < outputColumns.size(); i++) {
                        JsonNode value = item.get(multi ? outputColumns.get(i) : "value");
                        row.add(value == null || value.isNull() ? "" : value.asText());
                    }
                    printer.printRecord(row);
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(output);
                throw e;
            }

            if (includeProfile) outputWriteMs = (System.nanoTime() - outputWriteStarted) / 1_000_000.0;
            responseBuildStarted = includeProfile ? System.nanoTime() : 0L;
            ObjectNode result = JSON.createObjectNode();
            result.put("success", true);
            result.put("rows_processed", rows);
            result.put("group_count", groups.size());
            if (multi) {
                ArrayNode descriptions = result.putArray("aggregations");
                for (GroupAggregation aggregation : aggregations) {
                    ObjectNode description = descriptions.addObject();
                    description.put("operation", aggregation.operation);
                    if (!aggregation.numericColumn.isBlank()) description.put("numeric_column", aggregation.numericColumn);
                    description.put("output_column", aggregation.outputName);
                }
            } else {
                result.put("operation", aggregations.get(0).operation);
            }
            result.put("output_file", ROOT.relativize(output).toString());
            result.put("output_rows", results.size());
            if ("compact".equals(responseFormat)) {
                result.set("columns", JSON.valueToTree(outputColumns));
                ArrayNode compactRows = result.putArray("rows");
                for (JsonNode group : results) {
                    ArrayNode row = compactRows.addArray();
                    row.add(group.path("group").asText());
                    for (int i = 1; i < outputColumns.size(); i++) {
                        JsonNode value = group.get(multi ? outputColumns.get(i) : "value");
                        if (value == null || value.isNull()) row.addNull();
                        else row.add(value);
                    }
                }
            } else {
                result.set("groups", results);
                result.set("output_columns", JSON.valueToTree(outputColumns));
            }
            if (includeProfile) {
                ObjectNode profile = result.putObject("profile_ms");
                profile.put("scan_and_aggregate", scanAndAggregateMs);
                scanMetrics.writeTo(profile);
                profile.put("result_materialization", resultMaterializationMs);
                profile.put("output_write", outputWriteMs);
                profile.put("response_build", (System.nanoTime() - responseBuildStarted) / 1_000_000.0);
            }
            result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
            return result;
        }
    }

    private static final class ProfiledReader extends FilterReader {
        private long readNanos;
        ProfiledReader(Reader reader) { super(reader); }
        @Override public int read(char[] buffer, int offset, int length) throws IOException {
            long started = System.nanoTime();
            try { return super.read(buffer, offset, length); }
            finally { readNanos += System.nanoTime() - started; }
        }
        @Override public int read() throws IOException {
            long started = System.nanoTime();
            try { return super.read(); }
            finally { readNanos += System.nanoTime() - started; }
        }
        long readNanos() { return readNanos; }
    }

    private static final class ScanPhaseMetrics {
        long fileReadNanos;
        long csvParseNanos;
        long rowProcessingNanos;
        long numericConversionNanos;
        long aggregationNanos;
        void writeTo(ObjectNode profile) {
            profile.put("file_read", fileReadNanos / 1_000_000.0);
            profile.put("csv_parse", csvParseNanos / 1_000_000.0);
            profile.put("row_processing", rowProcessingNanos / 1_000_000.0);
            profile.put("numeric_conversion", numericConversionNanos / 1_000_000.0);
            profile.put("aggregation", aggregationNanos / 1_000_000.0);
        }
    }

    private static final class GroupAggregation {
        final String operation;
        final String numericColumn;
        final String outputName;
        int valueIndex = -1;

        GroupAggregation(String operation, String numericColumn, String outputName) {
            this.operation = operation;
            this.numericColumn = numericColumn;
            this.outputName = outputName;
        }
    }

    private static final class NumericAccumulator {
        long count;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        java.math.BigDecimal decimalSum;
        long integralDecimalSum;

        NumericAccumulator(boolean trackDecimalPrecision) {
            // Keep integral inputs in a primitive accumulator. Most CSV metrics
            // are whole numbers, so decimal rounding needs only one BigDecimal
            // conversion per group rather than one allocation per input row.
            decimalSum = null;
        }

        void add(double value, boolean trackDecimalPrecision) {
            sum += value;
            min = Math.min(min, value);
            max = Math.max(max, value);
            if (trackDecimalPrecision) {
                if (decimalSum != null) {
                    decimalSum = decimalSum.add(java.math.BigDecimal.valueOf(value));
                } else if (value == Math.rint(value) && value >= -0x1.0p63 && value < 0x1.0p63) {
                    try {
                        integralDecimalSum = Math.addExact(integralDecimalSum, (long) value);
                    } catch (ArithmeticException overflow) {
                        decimalSum = java.math.BigDecimal.valueOf(integralDecimalSum)
                            .add(java.math.BigDecimal.valueOf(value));
                    }
                } else {
                    decimalSum = java.math.BigDecimal.valueOf(integralDecimalSum)
                        .add(java.math.BigDecimal.valueOf(value));
                }
            }
            count++;
        }

        java.math.BigDecimal preciseSum() {
            return decimalSum != null ? decimalSum : java.math.BigDecimal.valueOf(integralDecimalSum);
        }
    }

    private static double roundedAggregate(NumericAccumulator metric, String operation, int decimalPlaces) {
        java.math.BigDecimal value = switch (operation) {
            case "sum" -> metric.preciseSum();
            case "mean" -> metric.preciseSum().divide(java.math.BigDecimal.valueOf(metric.count),
                decimalPlaces, java.math.RoundingMode.HALF_UP);
            case "min" -> java.math.BigDecimal.valueOf(metric.min);
            case "max" -> java.math.BigDecimal.valueOf(metric.max);
            default -> throw new IllegalArgumentException("Unsupported rounded aggregation: " + operation);
        };
        return value.setScale(decimalPlaces, java.math.RoundingMode.HALF_UP).doubleValue();
    }

    private static final class GroupAccumulator {
        long rows;
        final Map<String, NumericAccumulator> metrics = new HashMap<>();
    }

    private record CsvPageIndex(long fileSize, long modifiedNanos,
                                List<Long> checkpoints, long rowCount) {}
    private record CsvPageIndexLookup(CsvPageIndex index, boolean cacheHit, long buildNanos) {}

    private static ObjectNode readDatasetChunk(JsonNode a) throws IOException {
        Path file = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(file);
        JsonNode offsetNode = a.get("offset");
        JsonNode limitNode = a.get("limit");
        if (offsetNode == null || !offsetNode.isIntegralNumber() || !offsetNode.canConvertToLong() || offsetNode.asLong() < 0) {
            throw new IllegalArgumentException("offset은 0 이상의 정수여야 합니다.");
        }
        if (limitNode == null || !limitNode.isIntegralNumber() || !limitNode.canConvertToInt()
                || limitNode.asInt() < 1 || limitNode.asInt() > 500) {
            throw new IllegalArgumentException("limit은 1~500 사이의 정수여야 합니다.");
        }
        long offset = offsetNode.asLong();
        int limit = limitNode.asInt();

        CSVFormat headerFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        List<String> headers;
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = headerFormat.parse(reader)) {
            headers = parser.getHeaderNames();
            validateCsvHeaders(headers);
        }

        CsvPageIndexLookup indexLookup = getCsvPageIndex(file);
        CsvPageIndex index = indexLookup.index();
        long pageReadStarted = System.nanoTime();
        ArrayNode rows = JSON.createArrayNode();
        long returned = 0;
        if (offset < index.rowCount()) {
            long checkpointRow = (offset / CSV_PAGE_INDEX_STRIDE) * CSV_PAGE_INDEX_STRIDE;
            int checkpointIndex = Math.toIntExact(offset / CSV_PAGE_INDEX_STRIDE);
            long byteOffset = index.checkpoints().get(checkpointIndex);
            try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(file, StandardOpenOption.READ)) {
                channel.position(byteOffset);
                Reader reader = new BufferedReader(java.nio.channels.Channels.newReader(
                    channel, StandardCharsets.UTF_8.newDecoder(), -1));
                try (CSVParser parser = CSVFormat.DEFAULT.parse(reader)) {
                    long rowIndex = checkpointRow;
                    for (CSVRecord record : parser) {
                        checkCancellation();
                        if (rowIndex++ < offset) continue;
                        if (returned >= limit) break;
                        ArrayNode row = rows.addArray();
                        for (int i = 0; i < headers.size(); i++)
                            row.add(i < record.size() ? record.get(i) : "");
                        returned++;
                    }
                }
            }
        }
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.set("columns", JSON.valueToTree(headers));
        result.set("rows", rows);
        result.put("offset", offset);
        result.put("returned", returned);
        result.put("next_offset", offset + returned);
        result.put("has_more", offset + returned < index.rowCount());
        result.put("total_rows", index.rowCount());
        result.put("page_index_stride", CSV_PAGE_INDEX_STRIDE);
        result.put("index_cache_hit", indexLookup.cacheHit());
        result.put("index_build_ms", indexLookup.buildNanos() / 1_000_000.0);
        result.put("page_read_ms", (System.nanoTime() - pageReadStarted) / 1_000_000.0);
        return result;
    }

    private static CsvPageIndexLookup getCsvPageIndex(Path file) throws IOException {
        Path canonical = file.toRealPath();
        long size = Files.size(canonical);
        long modified = Files.getLastModifiedTime(canonical).to(java.util.concurrent.TimeUnit.NANOSECONDS);
        String key = canonical.toString();
        CsvPageIndex cached = CSV_PAGE_INDEXES.get(key);
        if (cached != null && cached.fileSize() == size && cached.modifiedNanos() == modified)
            return new CsvPageIndexLookup(cached, true, 0L);

        long buildStarted = System.nanoTime();
        List<Long> checkpoints = new ArrayList<>();
        long rowCount = 0;
        try (PushbackInputStream input = new PushbackInputStream(
                new BufferedInputStream(Files.newInputStream(canonical), 64 * 1024), 1)) {
            CsvRecordBoundary header = nextCsvRecord(input, 0L); // skip header
            long position = header == null ? size : header.end();
            while (position < size) {
                checkCancellation();
                CsvRecordBoundary record = nextCsvRecord(input, position);
                if (record == null || record.end() <= position) break;
                // Apache Commons CSV ignores physically empty lines by default.
                if (!record.empty()) {
                    if (rowCount % CSV_PAGE_INDEX_STRIDE == 0) checkpoints.add(record.start());
                    rowCount++;
                }
                position = record.end();
            }
        }
        CsvPageIndex built = new CsvPageIndex(size, modified, List.copyOf(checkpoints), rowCount);
        if (CSV_PAGE_INDEXES.size() >= MAX_CSV_PAGE_INDEXES && !CSV_PAGE_INDEXES.containsKey(key) && !CSV_PAGE_INDEXES.isEmpty())
            CSV_PAGE_INDEXES.remove(CSV_PAGE_INDEXES.keySet().iterator().next());
        CSV_PAGE_INDEXES.put(key, built);
        return new CsvPageIndexLookup(built, false, System.nanoTime() - buildStarted);
    }

    private record CsvRecordBoundary(long start, long end, boolean empty) {}

    // Reads sequentially through a large buffer. Pushback is limited to one byte
    // for quote/CR lookahead, avoiding the per-byte random seeks of RandomAccessFile.
    private static CsvRecordBoundary nextCsvRecord(PushbackInputStream input, long start) throws IOException {
        long position = start;
        boolean inQuotes = false;
        boolean atFieldStart = true;
        boolean hasContent = false;
        boolean consumed = false;
        while (true) {
            int value = input.read();
            if (value < 0) {
                return consumed ? new CsvRecordBoundary(start, position, !hasContent) : null;
            }
            position++;
            consumed = true;
            if (inQuotes) {
                if (value == '"') {
                    int next = input.read();
                    if (next == '"') {
                        position++;
                        hasContent = true;
                        continue;
                    }
                    inQuotes = false;
                    if (next >= 0) {
                        input.unread(next);
                    }
                } else {
                    hasContent = true;
                }
                continue;
            }
            if (value == '"' && atFieldStart) {
                inQuotes = true;
                atFieldStart = false;
                hasContent = true;
            } else if (value == ',') {
                atFieldStart = true;
                hasContent = true;
            } else if (value == '\n' || value == '\r') {
                if (value == '\r') {
                    int next = input.read();
                    if (next == '\n') {
                        position++;
                    } else if (next >= 0) {
                        input.unread(next);
                    }
                }
                return new CsvRecordBoundary(start, position, !hasContent);
            } else {
                atFieldStart = false;
                hasContent = true;
            }
        }
    }

    private static ObjectNode filter(JsonNode a) throws IOException {
        Path in = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(in);
        List<JsonNode> conditions = new ArrayList<>();
        JsonNode supplied = a.path("conditions");
        if (supplied.isArray() && !supplied.isEmpty()) {
            if (supplied.size() > 20) throw new IllegalArgumentException("필터 조건은 최대 20개까지 지정할 수 있습니다.");
            supplied.forEach(conditions::add);
        } else {
            conditions.add(a);
        }
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);
        if (!Set.of("and", "or").contains(logic))
            throw new IllegalArgumentException("condition_logic은 and 또는 or이어야 합니다.");
        int previewLimit = a.has("preview_limit") ? a.path("preview_limit").asInt(-1) : 20;
        if (previewLimit < 0 || previewLimit > 20)
            throw new IllegalArgumentException("preview_limit은 0~20이어야 합니다.");
        boolean includePreview = a.path("include_preview").asBoolean(true) && previewLimit > 0;
        String responseFormat = a.path("response_format").asText("json").toLowerCase(Locale.ROOT);
        if (!Set.of("json", "csv").contains(responseFormat))
            throw new IllegalArgumentException("response_format은 json 또는 csv여야 합니다.");

        Path out = outputFile("filtered-" + UUID.randomUUID() + ".csv");
        CSVFormat inputFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        ArrayNode preview = JSON.createArrayNode();
        try (Reader reader = Files.newBufferedReader(in, StandardCharsets.UTF_8);
             CSVParser parser = inputFormat.parse(reader);
             Writer writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            List<String> headers = parser.getHeaderNames();
            validateCsvHeaders(headers);
            int[] indexes = new int[conditions.size()];
            String[] operators = new String[conditions.size()];
            String[] values = new String[conditions.size()];
            for (int i = 0; i < conditions.size(); i++) {
                JsonNode condition = conditions.get(i);
                String column = requiredText(condition, "column");
                indexes[i] = headers.indexOf(column);
                if (indexes[i] < 0) throw new IllegalArgumentException("열을 찾을 수 없습니다: " + column);
                operators[i] = requiredText(condition, "operator");
                values[i] = requiredText(condition, "value");
            }
            printer.printRecord(headers);
            long kept = 0;
            for (CSVRecord record : parser) {
                checkCancellation();
                boolean matches = "and".equals(logic);
                for (int i = 0; i < conditions.size(); i++) {
                    boolean current = indexes[i] < record.size()
                        && compare(record.get(indexes[i]).trim(), operators[i], values[i]);
                    if ("and".equals(logic)) matches &= current;
                    else matches |= current;
                    if (("and".equals(logic) && !matches) || ("or".equals(logic) && matches)) break;
                }
                if (matches) {
                    printer.printRecord(record);
                    if (includePreview && preview.size() < previewLimit) {
                        ObjectNode item = preview.addObject();
                        for (int i = 0; i < headers.size(); i++)
                            item.put(headers.get(i), i < record.size() ? record.get(i) : "");
                    }
                    kept++;
                }
            }
            printer.flush();
            ObjectNode r = JSON.createObjectNode();
            r.put("success", true);
            r.put("output_file", ROOT.relativize(out).toString());
            r.put("rows_kept", kept);
            r.put("output_rows", kept);
            r.set("output_columns", JSON.valueToTree(headers));
            r.put("condition_count", conditions.size());
            r.put("condition_logic", logic);
            r.put("preview_included", includePreview);
            if (includePreview) {
                r.put("preview_limit", previewLimit);
                r.set("preview", preview);
            }
            if ("csv".equals(responseFormat)) {
                StringWriter csv = new StringWriter();
                try (CSVPrinter summary = new CSVPrinter(csv, CSVFormat.DEFAULT)) {
                    summary.printRecord("success", "output_file", "rows_kept", "condition_count", "condition_logic");
                    summary.printRecord("true", ROOT.relativize(out).toString(), kept, conditions.size(), logic);
                }
                r.put("__mcp_text", csv.toString());
            }
            return r;
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(out);
            throw e;
        }
    }


    private static final int SORT_CHUNK_ROWS = 5000;
    private static final long SORT_CHUNK_MEMORY_BUDGET_BYTES_DEFAULT = 8L * 1024 * 1024;
    private static final long SORT_CHUNK_MEMORY_BUDGET_BYTES_MAX = 32L * 1024 * 1024;

    private static long sortChunkMemoryBudgetBytes(JsonNode args) {
        long requested = args.path("sort_chunk_memory_budget_bytes").asLong(SORT_CHUNK_MEMORY_BUDGET_BYTES_DEFAULT);
        if (requested < 1024L * 1024 || requested > SORT_CHUNK_MEMORY_BUDGET_BYTES_MAX)
            throw new IllegalArgumentException("sort_chunk_memory_budget_bytes는 1MiB~32MiB 범위여야 합니다.");
        return requested;
    }


    private static ObjectNode pipelineSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        ObjectNode filters = p.putObject("filters");
        filters.put("type", "array");
        filters.put("maxItems", 20);
        ObjectNode condition = filters.putObject("items");
        condition.put("type", "object");
        ObjectNode cp = condition.putObject("properties");
        cp.putObject("column").put("type", "string");
        cp.putObject("operator").put("type", "string");
        cp.putObject("value").put("type", "string");
        ArrayNode cr = condition.putArray("required");
        cr.add("column"); cr.add("operator"); cr.add("value");
        condition.put("additionalProperties", false);
        p.putObject("condition_logic").put("type", "string")
            .set("enum", JSON.valueToTree(List.of("and", "or")));
        ObjectNode group = p.putObject("group");
        group.put("type", "object");
        ObjectNode gp = group.putObject("properties");
        gp.putObject("group_column").put("type", "string");
        ObjectNode aggs = gp.putObject("aggregations");
        aggs.put("type", "array");
        aggs.put("minItems", 1); aggs.put("maxItems", 10);
        ObjectNode agg = aggs.putObject("items");
        agg.put("type", "object");
        ObjectNode ap = agg.putObject("properties");
        ap.putObject("operation").put("type", "string");
        ap.putObject("numeric_column").put("type", "string");
        ArrayNode ar = agg.putArray("required"); ar.add("operation");
        agg.put("additionalProperties", false);
        gp.putObject("decimal_places").put("type", "integer").put("minimum", 0).put("maximum", 12);
        p.putObject("include_profile").put("type", "boolean").put("default", false);
        ArrayNode groupRequired = group.putArray("required");
        groupRequired.add("group_column"); groupRequired.add("aggregations");
        group.put("additionalProperties", false);
        ObjectNode sort = p.putObject("sort");
        sort.put("type", "object");
        ObjectNode sp = sort.putObject("properties");
        sp.putObject("column").put("type", "string");
        sp.putObject("sort_type").put("type", "string").set("enum", JSON.valueToTree(List.of("text", "numeric")));
        sp.putObject("order").put("type", "string").set("enum", JSON.valueToTree(List.of("asc", "desc")));
        ArrayNode sr = sort.putArray("required"); sr.add("column"); sr.add("sort_type"); sr.add("order");
        sort.put("additionalProperties", false);
        ArrayNode required = s.putArray("required"); required.add("file");
        s.put("additionalProperties", false);
        return s;
    }

    private static ObjectNode pipelineDataset(JsonNode a) throws IOException {
        long executionStarted = System.nanoTime();
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        JsonNode filters = a.path("filters");
        JsonNode group = a.path("group");
        JsonNode sort = a.path("sort");
        if ((!filters.isArray() || filters.isEmpty()) && !group.isObject() && !sort.isObject()) {
            throw new IllegalArgumentException("filters, group, sort 중 하나 이상을 지정해야 합니다.");
        }
        if (filters.isArray() && filters.size() > 20) {
            throw new IllegalArgumentException("필터 조건은 최대 20개까지 지정할 수 있습니다.");
        }
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);
        if (!Set.of("and", "or").contains(logic)) throw new IllegalArgumentException("condition_logic은 and 또는 or이어야 합니다.");
        if (group.isObject()) return pipelineDatasetStreamingGroup(a, executionStarted);

        List<String> headers;
        List<String[]> rows = new ArrayList<>();
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            headers = parser.getHeaderNames();
            validateCsvHeaders(headers);
            for (CSVRecord record : parser) {
                checkCancellation();
                String[] row = new String[headers.size()];
                for (int i = 0; i < row.length; i++) row[i] = i < record.size() ? record.get(i) : "";
                rows.add(row);
                if (rows.size() > 250_000 || (long) rows.size() * headers.size() > 5_000_000)
                    throw new IllegalArgumentException("pipeline_dataset 메모리 한도를 초과했습니다(최대 250,000행, 5,000,000셀). 더 큰 파일은 개별 도구를 사용하세요.");
            }
        }
        long inputRows = rows.size();
        ArrayNode steps = JSON.createArrayNode();

        if (filters.isArray() && !filters.isEmpty()) {
            int[] indexes = new int[filters.size()];
            String[] operators = new String[filters.size()];
            String[] values = new String[filters.size()];
            for (int i = 0; i < filters.size(); i++) {
                JsonNode condition = filters.get(i);
                indexes[i] = headers.indexOf(requiredText(condition, "column"));
                if (indexes[i] < 0) throw new IllegalArgumentException("필터 열을 찾을 수 없습니다.");
                operators[i] = requiredText(condition, "operator");
                values[i] = requiredText(condition, "value");
            }
            List<String[]> kept = new ArrayList<>(rows.size());
            for (String[] row : rows) {
                checkCancellation();
                boolean match = "and".equals(logic);
                for (int i = 0; i < indexes.length; i++) {
                    boolean current = compare(row[indexes[i]].trim(), operators[i], values[i]);
                    if ("and".equals(logic)) match &= current; else match |= current;
                    if (("and".equals(logic) && !match) || ("or".equals(logic) && match)) break;
                }
                if (match) kept.add(row);
            }
            rows = kept;
            ObjectNode step = steps.addObject();
            step.put("name", "filter"); step.put("input_rows", inputRows); step.put("output_rows", rows.size());
        }

        if (group.isObject()) {
            String groupColumn = requiredText(group, "group_column");
            int groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);
            JsonNode requested = group.path("aggregations");
            if (!requested.isArray() || requested.isEmpty() || requested.size() > 10)
                throw new IllegalArgumentException("group.aggregations는 1~10개여야 합니다.");
            List<GroupAggregation> aggregations = new ArrayList<>();
            Set<String> outputNames = new HashSet<>();
            for (JsonNode item : requested) {
                String operation = requiredText(item, "operation").toLowerCase(Locale.ROOT);
                String numericColumn = item.path("numeric_column").asText("").trim();
                if (!Set.of("count", "sum", "mean", "min", "max").contains(operation))
                    throw new IllegalArgumentException("지원 집계: count, sum, mean, min, max");
                if (!"count".equals(operation) && numericColumn.isBlank())
                    throw new IllegalArgumentException("count 외 집계에는 numeric_column이 필요합니다.");
                String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
                if (!outputNames.add(outputName)) throw new IllegalArgumentException("중복 집계 열: " + outputName);
                GroupAggregation aggregation = new GroupAggregation(operation, numericColumn, outputName);
                aggregation.valueIndex = numericColumn.isBlank() ? -1 : headers.indexOf(numericColumn);
                if (!"count".equals(operation) && aggregation.valueIndex < 0)
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + numericColumn);
                aggregations.add(aggregation);
            }
            int decimals = group.has("decimal_places") ? group.path("decimal_places").asInt(-1) : -1;
            if (group.has("decimal_places") && (decimals < 0 || decimals > 12))
                throw new IllegalArgumentException("decimal_places는 0~12 범위여야 합니다.");
            Map<String, GroupAccumulator> grouped = new LinkedHashMap<>();
            for (String[] row : rows) {
                checkCancellation();
                String key = row[groupIndex];
                GroupAccumulator acc = grouped.get(key);
                if (acc == null) {
                    if (grouped.size() >= 1000) throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    acc = new GroupAccumulator();
                    grouped.put(key, acc);
                }
                acc.rows++;
                for (GroupAggregation aggregation : aggregations) {
                    if (aggregation.valueIndex < 0) continue;
                    try {
                        double value = Double.parseDouble(row[aggregation.valueIndex].trim());
                        if (!Double.isFinite(value)) continue;
                        NumericAccumulator metric = acc.metrics.computeIfAbsent(aggregation.outputName, ignored -> new NumericAccumulator(decimals >= 0));
                        metric.add(value, decimals >= 0);
                    } catch (NumberFormatException ignored) { }
                }
            }
            List<String> groupedHeaders = new ArrayList<>(); groupedHeaders.add(groupColumn);
            for (GroupAggregation aggregation : aggregations) groupedHeaders.add(aggregation.outputName);
            List<String[]> groupedRows = new ArrayList<>(grouped.size());
            for (Map.Entry<String, GroupAccumulator> entry : grouped.entrySet()) {
                String[] row = new String[groupedHeaders.size()];
                row[0] = entry.getKey();
                for (int i = 0; i < aggregations.size(); i++) {
                    GroupAggregation aggregation = aggregations.get(i);
                    GroupAccumulator acc = entry.getValue();
                    if ("count".equals(aggregation.operation)) row[i + 1] = Long.toString(acc.rows);
                    else {
                        NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                        if (metric == null || metric.count == 0) row[i + 1] = "";
                        else {
                            double value = switch (aggregation.operation) {
                                case "sum" -> metric.sum;
                                case "mean" -> metric.sum / metric.count;
                                case "min" -> metric.min;
                                case "max" -> metric.max;
                                default -> throw new IllegalStateException("Unsupported aggregation");
                            };
                            if (decimals >= 0) value = roundedAggregate(metric, aggregation.operation, decimals);
                            row[i + 1] = Double.toString(value);
                        }
                    }
                }
                groupedRows.add(row);
            }
            ObjectNode step = steps.addObject();
            step.put("name", "group"); step.put("input_rows", rows.size()); step.put("output_rows", groupedRows.size());
            rows = groupedRows; headers = groupedHeaders;
        }

        if (sort.isObject()) {
            String column = requiredText(sort, "column");
            String sortType = requiredText(sort, "sort_type").toLowerCase(Locale.ROOT);
            String order = requiredText(sort, "order").toLowerCase(Locale.ROOT);
            if (!Set.of("text", "numeric").contains(sortType) || !Set.of("asc", "desc").contains(order))
                throw new IllegalArgumentException("sort_type 또는 order가 올바르지 않습니다.");
            int index = headers.indexOf(column);
            if (index < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
            if ("numeric".equals(sortType)) for (String[] row : rows) parseFiniteSortNumber(row[index]);
            final int sortIndex = index;
            rows.sort((left, right) -> compareSortValues(left[sortIndex], right[sortIndex], sortType, order));
            ObjectNode step = steps.addObject();
            step.put("name", "sort"); step.put("input_rows", rows.size()); step.put("output_rows", rows.size());
        }

        Path output = outputFile("pipeline-" + UUID.randomUUID() + ".csv");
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
        result.put("input_rows", inputRows);
        result.put("output_rows", rows.size());
        result.put("output_file", ROOT.relativize(output).toString());
        result.set("columns", JSON.valueToTree(headers));
        result.set("steps", steps);
        ArrayNode preview = result.putArray("preview");
        for (int i = 0; i < Math.min(10, rows.size()); i++) {
            ArrayNode row = preview.addArray();
            for (String value : rows.get(i)) row.add(value);
        }
        result.put("preview_rows", preview.size());
        result.put("pipeline_mode", "in_memory_single_read_single_write");
        result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
        return result;
    }


    /**
     * Grouped pipelines can aggregate directly while parsing the input CSV.
     * This avoids retaining every source row and allocating a second filtered
     * row list when the pipeline contains filter -> group -> optional sort.
     */
    private static ObjectNode pipelineDatasetStreamingGroup(JsonNode a, long executionStarted) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        JsonNode filters = a.path("filters");
        JsonNode group = a.path("group");
        JsonNode sort = a.path("sort");
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);

        List<String> headers;
        List<int[]> filterIndexes = new ArrayList<>();
        List<String> operators = new ArrayList<>();
        List<String> values = new ArrayList<>();
        List<GroupAggregation> aggregations = new ArrayList<>();
        String groupColumn = requiredText(group, "group_column");
        int groupIndex;
        int decimals = group.has("decimal_places") ? group.path("decimal_places").asInt(-1) : -1;
        if (group.has("decimal_places") && (decimals < 0 || decimals > 12))
            throw new IllegalArgumentException("decimal_places는 0~12 범위여야 합니다.");

        JsonNode requested = group.path("aggregations");
        if (!requested.isArray() || requested.isEmpty() || requested.size() > 10)
            throw new IllegalArgumentException("group.aggregations는 1~10개여야 합니다.");
        Set<String> outputNames = new HashSet<>();
        for (JsonNode item : requested) {
            String operation = requiredText(item, "operation").toLowerCase(Locale.ROOT);
            String numericColumn = item.path("numeric_column").asText("").trim();
            if (!Set.of("count", "sum", "mean", "min", "max").contains(operation))
                throw new IllegalArgumentException("지원 집계: count, sum, mean, min, max");
            if (!"count".equals(operation) && numericColumn.isBlank())
                throw new IllegalArgumentException("count 외 집계에는 numeric_column이 필요합니다.");
            String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
            if (!outputNames.add(outputName)) throw new IllegalArgumentException("중복 집계 열: " + outputName);
            aggregations.add(new GroupAggregation(operation, numericColumn, outputName));
        }

        Map<String, GroupAccumulator> grouped = new LinkedHashMap<>();
        long inputRows = 0;
        long filteredRows = 0;
        boolean includeProfile = a.path("include_profile").asBoolean(false);
        long scanStarted = includeProfile ? System.nanoTime() : 0L;
        double scanAndAggregateMs = 0.0;
        double resultMaterializationMs = 0.0;
        double sortMs = 0.0;
        double outputWriteMs = 0.0;
        ScanPhaseMetrics scanMetrics = new ScanPhaseMetrics();
        try (ProfiledCsvReader parser = new ProfiledCsvReader(input, includeProfile)) {
            headers = parser.headers();
            validateCsvHeaders(headers);
            groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);

            for (GroupAggregation aggregation : aggregations) {
                aggregation.valueIndex = aggregation.numericColumn.isBlank()
                    ? -1 : headers.indexOf(aggregation.numericColumn);
                if (!"count".equals(aggregation.operation) && aggregation.valueIndex < 0)
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + aggregation.numericColumn);
            }

            boolean hasFilters = filters.isArray() && !filters.isEmpty();
            if (hasFilters) {
                for (JsonNode condition : filters) {
                    String column = requiredText(condition, "column");
                    int index = headers.indexOf(column);
                    if (index < 0) throw new IllegalArgumentException("필터 열을 찾을 수 없습니다: " + column);
                    filterIndexes.add(new int[] { index });
                    operators.add(requiredText(condition, "operator"));
                    values.add(requiredText(condition, "value"));
                }
            }

            String[] record;
            while ((record = parser.nextRecord()) != null) {
                long rowStarted = includeProfile ? System.nanoTime() : 0L;
                long numericStartedTotal = scanMetrics.numericConversionNanos;
                long aggregationStartedTotal = scanMetrics.aggregationNanos;
                checkCancellation();
                inputRows++;
                if (inputRows > 250_000 || inputRows * headers.size() > 5_000_000)
                    throw new IllegalArgumentException("pipeline_dataset 메모리 한도를 초과했습니다(최대 250,000행, 5,000,000셀). 더 큰 파일은 개별 도구를 사용하세요.");

                boolean matches = true;
                if (hasFilters) {
                    matches = "and".equals(logic);
                    for (int i = 0; i < filterIndexes.size(); i++) {
                        int index = filterIndexes.get(i)[0];
                        boolean current = index < record.length
                            && compare(record[index].trim(), operators.get(i), values.get(i));
                        if ("and".equals(logic)) matches &= current;
                        else matches |= current;
                        if (("and".equals(logic) && !matches) || ("or".equals(logic) && matches)) break;
                    }
                }
                if (!matches) {
                    if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted);
                    continue;
                }
                filteredRows++;

                String key = groupIndex < record.length ? record[groupIndex] : "";
                GroupAccumulator acc = grouped.get(key);
                if (acc == null) {
                    if (grouped.size() >= 1000)
                        throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    acc = new GroupAccumulator();
                    grouped.put(key, acc);
                }
                acc.rows++;
                for (GroupAggregation aggregation : aggregations) {
                    if (aggregation.valueIndex < 0 || aggregation.valueIndex >= record.length) continue;
                    try {
                        long numericStarted = includeProfile ? System.nanoTime() : 0L;
                        String numericText = record[aggregation.valueIndex];
                        if (numericText == null || numericText.isBlank()) continue;
                        double value = Double.parseDouble(numericText.trim());
                        if (includeProfile) scanMetrics.numericConversionNanos += System.nanoTime() - numericStarted;
                        if (!Double.isFinite(value)) continue;
                        long aggregationStarted = includeProfile ? System.nanoTime() : 0L;
                        NumericAccumulator metric = acc.metrics.computeIfAbsent(
                            aggregation.outputName, ignored -> new NumericAccumulator(decimals >= 0));
                        metric.add(value, decimals >= 0);
                        if (includeProfile) scanMetrics.aggregationNanos += System.nanoTime() - aggregationStarted;
                    } catch (NumberFormatException ignored) { }
                }
                if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted
                    - (scanMetrics.numericConversionNanos - numericStartedTotal)
                    - (scanMetrics.aggregationNanos - aggregationStartedTotal));
            }
            if (includeProfile) scanMetrics.fileReadNanos = parser.readNanos();
        }

        if (includeProfile) {
            scanAndAggregateMs = (System.nanoTime() - scanStarted) / 1_000_000.0;
            scanMetrics.csvParseNanos = Math.max(0L, System.nanoTime() - scanStarted
                - scanMetrics.fileReadNanos - scanMetrics.rowProcessingNanos
                - scanMetrics.numericConversionNanos - scanMetrics.aggregationNanos);
        }
        long materializationStarted = includeProfile ? System.nanoTime() : 0L;
        ArrayNode steps = JSON.createArrayNode();
        if (filters.isArray() && !filters.isEmpty()) {
            ObjectNode step = steps.addObject();
            step.put("name", "filter");
            step.put("input_rows", inputRows);
            step.put("output_rows", filteredRows);
        }

        List<String> outputHeaders = new ArrayList<>();
        outputHeaders.add(groupColumn);
        for (GroupAggregation aggregation : aggregations) outputHeaders.add(aggregation.outputName);
        List<String[]> rows = new ArrayList<>(grouped.size());
        for (Map.Entry<String, GroupAccumulator> entry : grouped.entrySet()) {
            String[] row = new String[outputHeaders.size()];
            row[0] = entry.getKey();
            GroupAccumulator acc = entry.getValue();
            for (int i = 0; i < aggregations.size(); i++) {
                GroupAggregation aggregation = aggregations.get(i);
                if ("count".equals(aggregation.operation)) {
                    row[i + 1] = Long.toString(acc.rows);
                    continue;
                }
                NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                if (metric == null || metric.count == 0) {
                    row[i + 1] = "";
                    continue;
                }
                double value = switch (aggregation.operation) {
                    case "sum" -> metric.sum;
                    case "mean" -> metric.sum / metric.count;
                    case "min" -> metric.min;
                    case "max" -> metric.max;
                    default -> throw new IllegalStateException("Unsupported aggregation");
                };
                if (decimals >= 0) value = roundedAggregate(metric, aggregation.operation, decimals);
                if (!Double.isFinite(value))
                    throw new IllegalArgumentException("집계 결과가 유효한 숫자 범위를 벗어났습니다.");
                row[i + 1] = Double.toString(value);
            }
            rows.add(row);
        }
        ObjectNode groupStep = steps.addObject();
        groupStep.put("name", "group");
        groupStep.put("input_rows", filteredRows);
        groupStep.put("output_rows", rows.size());

        if (includeProfile) resultMaterializationMs = (System.nanoTime() - materializationStarted) / 1_000_000.0;
        if (sort.isObject()) {
            long sortStarted = includeProfile ? System.nanoTime() : 0L;
            String column = requiredText(sort, "column");
            String sortType = requiredText(sort, "sort_type").toLowerCase(Locale.ROOT);
            String order = requiredText(sort, "order").toLowerCase(Locale.ROOT);
            if (!Set.of("text", "numeric").contains(sortType) || !Set.of("asc", "desc").contains(order))
                throw new IllegalArgumentException("sort_type 또는 order가 올바르지 않습니다.");
            int sortIndex = outputHeaders.indexOf(column);
            if (sortIndex < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
            if ("numeric".equals(sortType)) for (String[] row : rows) parseFiniteSortNumber(row[sortIndex]);
            final int index = sortIndex;
            rows.sort((left, right) -> compareSortValues(left[index], right[index], sortType, order));
            ObjectNode sortStep = steps.addObject();
            sortStep.put("name", "sort");
            sortStep.put("input_rows", rows.size());
            sortStep.put("output_rows", rows.size());
            if (includeProfile) sortMs = (System.nanoTime() - sortStarted) / 1_000_000.0;
        }

        long outputWriteStarted = includeProfile ? System.nanoTime() : 0L;
        Path output = outputFile("pipeline-" + UUID.randomUUID() + ".csv");
        try (Writer writer = new BufferedWriter(Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), 64 * 1024);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            printer.printRecord(outputHeaders);
            for (String[] row : rows) {
                checkCancellation();
                printer.printRecord((Object[]) row);
            }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output);
            throw e;
        }

        if (includeProfile) outputWriteMs = (System.nanoTime() - outputWriteStarted) / 1_000_000.0;
        long responseBuildStarted = includeProfile ? System.nanoTime() : 0L;
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.put("input_rows", inputRows);
        result.put("output_rows", rows.size());
        result.put("output_file", ROOT.relativize(output).toString());
        result.set("columns", JSON.valueToTree(outputHeaders));
        result.set("steps", steps);
        ArrayNode preview = result.putArray("preview");
        for (int i = 0; i < Math.min(10, rows.size()); i++) {
            ArrayNode row = preview.addArray();
            for (String value : rows.get(i)) row.add(value);
        }
        result.put("preview_rows", preview.size());
        result.put("pipeline_mode", "streaming_group_single_read_single_write");
        if (includeProfile) {
            ObjectNode profile = result.putObject("profile_ms");
            profile.put("scan_filter_aggregate", scanAndAggregateMs);
            scanMetrics.writeTo(profile);
            profile.put("result_materialization", resultMaterializationMs);
            profile.put("sort", sortMs);
            profile.put("output_write", outputWriteMs);
            profile.put("response_build", (System.nanoTime() - responseBuildStarted) / 1_000_000.0);
        }
        result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
        return result;
    }


    private static ObjectNode sortDataset(JsonNode a) throws IOException {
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

        // Keep small CSVs in memory only when the conservative estimate fits the live JVM budget.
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
        // Wait up to PERMIT_WAIT_SECONDS for a free slot; after that reject instead of queueing forever.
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
        Files.createDirectories(OUTPUT);
        Path tempDir = Files.createTempDirectory(OUTPUT, "sort-runs-");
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
                List<String[]> chunk = new ArrayList<>(SORT_CHUNK_ROWS);
                long chunkEstimatedMemoryBytes = 0;
                for (CSVRecord record : parser) {
                    checkCancellation();
                    String[] row = new String[headers.size()];
                    for (int i = 0; i < headers.size(); i++) row[i] = i < record.size() ? record.get(i) : "";
                    if ("numeric".equals(sortType)) parseFiniteSortNumber(row[columnIndex]);
                    chunk.add(row);
                    chunkEstimatedMemoryBytes += estimateSortRowMemory(row);
                    maxRowMergeBytes = Math.max(maxRowMergeBytes, ExternalSortSupport.estimateMergeRowBytes(row));
                    if (chunk.size() >= SORT_CHUNK_ROWS || chunkEstimatedMemoryBytes >= chunkMemoryBudgetBytes) {
                        maxChunkRowsUsed = Math.max(maxChunkRowsUsed, chunk.size());
                        runFiles.add(writeSortRun(tempDir, headers, chunk, columnIndex, sortType, order));
                        chunk = new ArrayList<>(SORT_CHUNK_ROWS);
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
        result.put("sort_chunk_memory_budget_bytes", SORT_CHUNK_MEMORY_BUDGET_BYTES_DEFAULT);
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

    private static double parseFiniteSortNumber(String raw) {
        String value = raw == null ? "" : raw.trim();
        try {
            double parsed = Double.parseDouble(value);
            if (!Double.isFinite(parsed)) throw new NumberFormatException();
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("숫자 정렬 열에 숫자가 아닌 값이 있습니다: " + value);
        }
    }

    private static int compareSortValues(String left, String right, String sortType, String order) {
        int compared = "numeric".equals(sortType)
            ? Double.compare(parseFiniteSortNumber(left), parseFiniteSortNumber(right))
            : String.CASE_INSENSITIVE_ORDER.compare(left, right);
        return "desc".equals(order) ? -compared : compared;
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

    private static void requireCsvSize(Path file) throws IOException {
        long size = Files.size(file);
        if (size > MAX_CSV_BYTES) {
            throw new IllegalArgumentException("CSV 파일은 25 MiB 이하만 처리할 수 있습니다.");
        }
    }

    private static void validateCsvHeaders(List<String> headers) {
        if (headers.isEmpty() || headers.size() > MAX_CSV_COLUMNS) {
            throw new IllegalArgumentException("CSV 열 수는 1~256개로 제한됩니다.");
        }
        for (String header : headers) {
            if (header == null || header.isBlank()) {
                throw new IllegalArgumentException("CSV 헤더 이름은 비어 있을 수 없습니다.");
            }
        }
    }

    private static boolean compare(String x, String op, String y) {
        String normalized = switch (op.trim().toLowerCase(Locale.ROOT)) {
            case "=", "==" -> "eq";
            case "!=", "<>" -> "ne";
            case ">" -> "gt";
            case ">=" -> "gte";
            case "<" -> "lt";
            case "<=" -> "lte";
            default -> op.trim().toLowerCase(Locale.ROOT);
        };
        try {
            double a = Double.parseDouble(x), b = Double.parseDouble(y);
            return switch (normalized) {
                case "eq" -> a == b;
                case "ne" -> a != b;
                case "gt" -> a > b;
                case "gte" -> a >= b;
                case "lt" -> a < b;
                case "lte" -> a <= b;
                default -> false;
            };
        } catch (NumberFormatException e) {
            return switch (normalized) {
                case "eq" -> x.equals(y);
                case "ne" -> !x.equals(y);
                case "contains" -> x.contains(y);
                default -> false;
            };
        }
    }

    private static ObjectNode addColumnDataset(JsonNode a) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        String newColumn = requiredText(a, "new_column");
        String sourceColumn = requiredText(a, "source_column");
        String operation = requiredText(a, "operation").toLowerCase(Locale.ROOT);
        double value = requiredDouble(a, "value");
        if (!Set.of("add", "subtract", "multiply", "divide").contains(operation)) {
            throw new IllegalArgumentException("operation은 add, subtract, multiply, divide 중 하나여야 합니다.");
        }
        if ("divide".equals(operation) && value == 0.0) {
            throw new IllegalArgumentException("0으로 나눌 수 없습니다.");
        }

        Path output = outputFile("column-" + UUID.randomUUID() + ".csv");
        CSVFormat inputFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        ArrayNode preview = JSON.createArrayNode();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = inputFormat.parse(reader);
             Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                 StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            List<String> headers = new ArrayList<>(parser.getHeaderNames());
            validateCsvHeaders(headers);
            int sourceIndex = headers.indexOf(sourceColumn);
            if (sourceIndex < 0) throw new IllegalArgumentException("원본 열을 찾을 수 없습니다: " + sourceColumn);
            if (headers.contains(newColumn)) throw new IllegalArgumentException("새 열 이름이 이미 존재합니다: " + newColumn);
            if (headers.size() >= MAX_CSV_COLUMNS) throw new IllegalArgumentException("CSV 열 수는 최대 256개로 제한됩니다.");
            headers.add(newColumn);
            printer.printRecord(headers);

            long rows = 0;
            for (CSVRecord record : parser) {
                checkCancellation();
                if (sourceIndex >= record.size()) throw new IllegalArgumentException("원본 열에 값이 없는 행이 있습니다.");
                String raw = record.get(sourceIndex).trim();
                double source;
                try {
                    source = Double.parseDouble(raw);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("원본 열에 숫자가 아닌 값이 있습니다: " + raw);
                }
                if (!Double.isFinite(source)) throw new IllegalArgumentException("원본 열에 유효하지 않은 숫자가 있습니다: " + raw);
                double calculated = switch (operation) {
                    case "add" -> source + value;
                    case "subtract" -> source - value;
                    case "multiply" -> source * value;
                    case "divide" -> source / value;
                    default -> throw new IllegalStateException("Unexpected operation");
                };
                if (!Double.isFinite(calculated)) throw new IllegalArgumentException("계산 결과가 유효한 숫자 범위를 벗어났습니다.");
                List<String> row = new ArrayList<>(headers.size());
                for (int i = 0; i < headers.size() - 1; i++) row.add(i < record.size() ? record.get(i) : "");
                row.add(Double.toString(calculated));
                printer.printRecord(row);
                if (preview.size() < 20) {
                    ObjectNode item = preview.addObject();
                    for (int i = 0; i < headers.size() - 1; i++) item.put(headers.get(i), row.get(i));
                    item.put(newColumn, calculated);
                }
                rows++;
            }
            printer.flush();
            ObjectNode result = JSON.createObjectNode();
            result.put("success", true);
            result.put("output_file", ROOT.relativize(output).toString());
            result.put("output_rows", rows);
            result.set("output_columns", JSON.valueToTree(headers));
            result.put("new_column", newColumn);
            result.put("source_column", sourceColumn);
            result.put("operation", operation);
            result.put("value", value);
            result.set("preview", preview);
            return result;
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output);
            throw e;
        }
    }

    private static ObjectNode transform(JsonNode a) throws IOException {
        Path in = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(in);
        String name = requiredText(a, "output");
        if (name.contains("/") || name.contains("\\") || name.contains(".."))
            throw new IllegalArgumentException("출력 파일명만 지정할 수 있습니다.");
        Path out = outputFile(name);
        if (in.toAbsolutePath().normalize().equals(out.toAbsolutePath().normalize())
                || (Files.exists(out) && Files.isSameFile(in, out))) {
            throw new IllegalArgumentException("입력 파일과 출력 파일은 같을 수 없습니다.");
        }
        Path[] tempOutput = new Path[1];
        List<String> selected = new ArrayList<>();
        List<String> dropped = new ArrayList<>();
        Map<String, String> renamed = new LinkedHashMap<>();
        if (a.has("select_columns")) {
            JsonNode values = a.path("select_columns");
            if (!values.isArray() || values.isEmpty())
                throw new IllegalArgumentException("select_columns는 비어 있지 않은 배열이어야 합니다.");
            for (JsonNode value : values) {
                if (!value.isTextual() || value.asText().isBlank())
                    throw new IllegalArgumentException("select_columns에는 열 이름 문자열만 지정할 수 있습니다.");
                if (selected.contains(value.asText()))
                    throw new IllegalArgumentException("선택 열 이름이 중복되었습니다: " + value.asText());
                selected.add(value.asText());
            }
        }
        if (a.has("drop_columns")) {
            JsonNode values = a.path("drop_columns");
            if (!values.isArray() || values.isEmpty())
                throw new IllegalArgumentException("drop_columns는 비어 있지 않은 배열이어야 합니다.");
            for (JsonNode value : values) {
                if (!value.isTextual() || value.asText().isBlank())
                    throw new IllegalArgumentException("drop_columns에는 열 이름 문자열만 지정할 수 있습니다.");
                if (dropped.contains(value.asText()))
                    throw new IllegalArgumentException("제거 열 이름이 중복되었습니다: " + value.asText());
                dropped.add(value.asText());
            }
        }
        if (!selected.isEmpty() && !dropped.isEmpty())
            throw new IllegalArgumentException("select_columns와 drop_columns는 함께 사용할 수 없습니다.");
        if (a.has("rename_columns")) {
            JsonNode mappings = a.path("rename_columns");
            if (!mappings.isObject() || mappings.isEmpty())
                throw new IllegalArgumentException("rename_columns는 비어 있지 않은 객체여야 합니다.");
            mappings.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isTextual() || entry.getValue().asText().isBlank())
                    throw new IllegalArgumentException("변경할 열 이름은 비어 있지 않은 문자열이어야 합니다.");
                renamed.put(entry.getKey(), entry.getValue().asText());
            });
        }
        try (Reader reader = Files.newBufferedReader(in, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            List<String> sourceHeaders = parser.getHeaderNames();
            validateCsvHeaders(sourceHeaders);
            for (String column : selected)
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("선택한 열을 찾을 수 없습니다: " + column);
            for (String column : dropped)
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("제거할 열을 찾을 수 없습니다: " + column);
            for (String column : renamed.keySet())
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("이름을 변경할 열을 찾을 수 없습니다: " + column);
            List<String> outputHeaders = new ArrayList<>();
            for (String header : sourceHeaders) {
                if (!selected.isEmpty() && !selected.contains(header)) continue;
                if (dropped.contains(header)) continue;
                outputHeaders.add(renamed.getOrDefault(header, header));
            }
            if (outputHeaders.isEmpty()) throw new IllegalArgumentException("변환 후 열이 하나도 남지 않습니다.");
            if (new HashSet<>(outputHeaders).size() != outputHeaders.size())
                throw new IllegalArgumentException("변환 후 열 이름이 중복됩니다.");
            long rows = 0;
            tempOutput[0] = Files.createTempFile(out.getParent(), ".transform-", ".tmp");
            try (Writer writer = Files.newBufferedWriter(tempOutput[0], StandardCharsets.UTF_8);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT.builder()
                     .setHeader(outputHeaders.toArray(String[]::new)).get())) {
                for (CSVRecord record : parser) {
                    checkCancellation();
                    List<String> values = new ArrayList<>();
                    for (String header : sourceHeaders) {
                        if (!selected.isEmpty() && !selected.contains(header)) continue;
                        if (dropped.contains(header)) continue;
                        values.add(record.get(header));
                    }
                    printer.printRecord(values);
                    rows++;
                }
            }
            try {
                Files.move(tempOutput[0], out, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tempOutput[0], out, StandardCopyOption.REPLACE_EXISTING);
            }
            tempOutput[0] = null;
            ObjectNode result = JSON.createObjectNode();
            result.put("success", true);
            result.put("output_file", ROOT.relativize(out).toString());
            result.put("bytes", Files.size(out));
            result.put("output_rows", rows);
            result.set("output_columns", JSON.valueToTree(outputHeaders));
            return result;
        } catch (IOException | RuntimeException e) {
            if (tempOutput[0] != null) Files.deleteIfExists(tempOutput[0]);
            throw e;
        }
    }

    private static ObjectNode transformSchema() {
        ObjectNode schema = JSON.createObjectNode();
        schema.put("type", "object");
        ObjectNode properties = schema.putObject("properties");
        properties.putObject("file").put("type", "string");
        properties.putObject("output").put("type", "string");
        ObjectNode select = properties.putObject("select_columns");
        select.put("type", "array");
        select.putObject("items").put("type", "string");
        ObjectNode drop = properties.putObject("drop_columns");
        drop.put("type", "array");
        drop.putObject("items").put("type", "string");
        ObjectNode rename = properties.putObject("rename_columns");
        rename.put("type", "object");
        rename.putObject("additionalProperties").put("type", "string");
        ArrayNode required = schema.putArray("required");
        required.add("file");
        required.add("output");
        schema.put("additionalProperties", false);
        return schema;
    }

    private static synchronized ObjectNode submit(JsonNode a) {
        cleanupExpiredTasks();
        if (TASKS.size() >= MAX_TRACKED_TASKS) {
            throw new IllegalStateException("작업 기록이 가득 찼습니다. 완료된 작업을 정리한 뒤 다시 시도하세요.");
        }
        String id = UUID.randomUUID().toString();
        Future<JsonNode> f;
        try {
            String toolName = a.path("tool_name").asText("calculate");
            JsonNode arguments = a.has("arguments") ? a.path("arguments").deepCopy() : a.deepCopy();
            if (!Set.of("calculate", "matrix_operation", "analyze_dataset", "group_dataset",
                    "read_dataset_chunk", "sort_dataset", "filter_dataset", "transform_file", "add_column_dataset",
                    "routine_suggest", "memory_tidy").contains(toolName)) {
                throw new IllegalArgumentException("비동기 실행을 지원하지 않는 도구입니다: " + toolName);
            }
            f = JOBS.submit(() -> {
                try { return runAsyncTool(toolName, arguments); }
                finally { TASK_COMPLETED_AT.put(id, System.currentTimeMillis()); }
            });
        } catch (RejectedExecutionException e) {
            throw new IllegalStateException("작업 대기열이 가득 찼습니다. 잠시 후 다시 시도하세요.");
        }
        TASKS.put(id, f);
        ObjectNode r = JSON.createObjectNode();
        r.put("success", true);
        r.put("task_id", id);
        return r;
    }


    /**
     * The Eve app submits, polls once, then sleeps for hours, longer than results are kept.
     * These jobs take milliseconds, so wait briefly and let that one poll find the result.
     */
    private static void awaitAssistTask(String toolName, String taskId) {
        Future<JsonNode> f = EveAssist.TOOLS.contains(toolName) ? TASKS.get(taskId) : null;
        if (f == null) return;
        try {
            f.get(ASSIST_WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | CancellationException | TimeoutException e) {
            // The task keeps its own state; get_task_status and get_task_result report it.
        }
    }

    private static JsonNode runAsyncTool(String name, JsonNode arguments) throws Exception {
        JsonNode result = switch (name) {
            case "calculate" -> calculate(arguments);
            case "matrix_operation" -> matrix(arguments);
            case "analyze_dataset" -> analyze(arguments);
            case "group_dataset" -> groupDataset(arguments);
            case "read_dataset_chunk" -> readDatasetChunk(arguments);
            case "sort_dataset" -> sortDataset(arguments);
            case "filter_dataset" -> filter(arguments);
            case "transform_file" -> transform(arguments);
            case "add_column_dataset" -> addColumnDataset(arguments);
            case "routine_suggest" -> EveAssist.routineSuggest(arguments);
            case "memory_tidy" -> EveAssist.memoryTidy(arguments);
            default -> throw new IllegalArgumentException("지원하지 않는 비동기 도구입니다: " + name);
        };
        if (Set.of("analyze_dataset", "group_dataset", "sort_dataset", "filter_dataset",
                "transform_file", "add_column_dataset").contains(name)) {
            R2StorageSync.persistToolResult(name, result, INPUT, OUTPUT);
        }
        return result;
    }

    private static ObjectNode taskStatus(JsonNode a) {
        Future<JsonNode> f = task(a);
        ObjectNode r = JSON.createObjectNode();
        r.put("task_id", requiredText(a, "task_id"));
        r.put("status", f.isCancelled() ? "cancelled" : f.isDone() ? "completed" : "running");
        return r;
    }

    private static ObjectNode taskResult(JsonNode a) throws Exception {
        Future<JsonNode> f = task(a);
        if (!f.isDone()) throw new IllegalStateException("작업이 아직 완료되지 않았습니다.");
        if (f.isCancelled()) throw new IllegalStateException("작업이 취소되었습니다.");
        ObjectNode r = JSON.createObjectNode();
        r.set("result", f.get());
        return r;
    }

    private static ObjectNode acknowledge(JsonNode a) {
        String id = requiredText(a, "task_id");
        Future<JsonNode> f = task(a);
        if (!f.isDone()) throw new IllegalStateException("실행 중인 작업은 확인 처리할 수 없습니다.");
        TASKS.remove(id, f);
        TASK_COMPLETED_AT.remove(id);
        ObjectNode r = JSON.createObjectNode();
        r.put("acknowledged", true);
        r.put("task_id", id);
        return r;
    }

    private static void cleanupExpiredTasks() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Future<JsonNode>> entry : TASKS.entrySet()) {
            String id = entry.getKey();
            Future<JsonNode> future = entry.getValue();
            if (future.isDone()) {
                long completedAt = TASK_COMPLETED_AT.computeIfAbsent(id, ignored -> now);
                if (now - completedAt >= TASK_RESULT_TTL_MS) {
                    TASKS.remove(id, future);
                    TASK_COMPLETED_AT.remove(id);
                }
            }
        }
    }

    private static ObjectNode cancel(JsonNode a) {
        Future<JsonNode> f = task(a);
        boolean cancelled = f.cancel(true);
        ObjectNode r = JSON.createObjectNode();
        r.put("cancelled", cancelled);
        if (cancelled) {
            // Future.cancel(true) accepts the request and interrupts a running worker;
            // the worker may still need time to unwind and release resources.
            r.put("status", "cancellation_requested");
        } else if (f.isCancelled()) {
            r.put("status", "already_cancelled");
        } else if (f.isDone()) {
            r.put("status", "already_completed");
        } else {
            r.put("status", "not_cancelled");
        }
        return r;
    }

    private static Future<JsonNode> task(JsonNode a) {
        cleanupExpiredTasks();
        String id = requiredText(a, "task_id");
        Future<JsonNode> f = TASKS.get(id);
        if (f == null) throw new IllegalArgumentException("작업을 찾을 수 없습니다.");
        return f;
    }

    private static final class ProfiledCsvReader implements AutoCloseable {
        private final Reader reader;
        private final ProfiledReader profiledReader;
        private final CsvParser parser;
        private final List<String> headers;

        ProfiledCsvReader(Path file, boolean includeProfile) throws IOException {
            Reader source = Files.newBufferedReader(file, StandardCharsets.UTF_8);
            this.profiledReader = includeProfile ? new ProfiledReader(source) : null;
            this.reader = includeProfile ? profiledReader : source;
            CsvParserSettings settings = new CsvParserSettings();
            settings.setHeaderExtractionEnabled(true);
            settings.setLineSeparatorDetectionEnabled(true);
            settings.setSkipEmptyLines(true);
            settings.setCommentProcessingEnabled(false);
            settings.setIgnoreLeadingWhitespaces(false);
            settings.setIgnoreTrailingWhitespaces(false);
            settings.setMaxCharsPerColumn(-1);
            settings.setNormalizeLineEndingsWithinQuotes(false);
            settings.setReadInputOnSeparateThread(false);
            settings.setInputBufferSize(64 * 1024);
            this.parser = new CsvParser(settings);
            this.parser.beginParsing(reader);
            String[] parsedHeaders = parser.getContext().headers();
            this.headers = parsedHeaders == null ? List.of() : Arrays.asList(parsedHeaders);
        }

        List<String> headers() { return headers; }
        long readNanos() { return profiledReader == null ? 0L : profiledReader.readNanos(); }
        String[] nextRecord() { return parser.parseNext(); }

        @Override
        public void close() throws IOException {
            try { parser.stopParsing(); }
            finally { reader.close(); }
        }
    }

    private static Path readableDatasetFile(String name) {
        if (name.startsWith("data/output/")) {
            String filename = name.substring("data/output/".length());
            if (filename.isBlank() || filename.contains("/") || filename.contains("\\")
                    || filename.equals(".") || filename.equals(".."))
                throw new IllegalArgumentException("출력 파일은 data/output 바로 아래의 파일만 읽을 수 있습니다.");
            try {
                Path outputRoot = OUTPUT.toRealPath();
                Path p = OUTPUT.resolve(filename).normalize();
                if (!p.startsWith(OUTPUT) || !Files.isRegularFile(p))
                    throw new IllegalArgumentException("data/output 내부의 기존 파일만 읽을 수 있습니다.");
                Path real = p.toRealPath();
                if (!real.startsWith(outputRoot))
                    throw new IllegalArgumentException("심볼릭 링크를 통한 출력 파일 접근은 허용되지 않습니다.");
                return real;
            } catch (IOException e) {
                throw new IllegalArgumentException("출력 파일 경로를 확인할 수 없습니다.", e);
            }
        }
        return inputFile(name);
    }

    private static Path inputFile(String name) {
        if (name.contains("/") || name.contains("\\") || name.equals(".") || name.equals(".."))
            throw new IllegalArgumentException("입력 파일명만 지정할 수 있습니다.");
        try {
            Path inputRoot = INPUT.toRealPath();
            Path p = INPUT.resolve(name).normalize();
            if (!p.startsWith(INPUT) || !Files.isRegularFile(p))
                throw new IllegalArgumentException("data/input 내부의 기존 파일만 사용할 수 있습니다.");
            Path real = p.toRealPath();
            if (!real.startsWith(inputRoot))
                throw new IllegalArgumentException("심볼릭 링크를 통한 입력 파일 접근은 허용되지 않습니다.");
            return real;
        } catch (IOException e) {
            throw new IllegalArgumentException("입력 파일 경로를 확인할 수 없습니다.", e);
        }
    }

    private static Path outputFile(String name) throws IOException {
        if (name.isBlank() || name.contains("/") || name.contains("\\") || name.equals(".") || name.equals(".."))
            throw new IllegalArgumentException("출력 파일명만 지정할 수 있습니다.");
        Files.createDirectories(OUTPUT);
        if (Files.isSymbolicLink(OUTPUT))
            throw new IllegalArgumentException("출력 폴더가 심볼릭 링크이면 사용할 수 없습니다.");
        Path p = OUTPUT.resolve(name).normalize();
        if (!p.startsWith(OUTPUT) || Files.isSymbolicLink(p))
            throw new IllegalArgumentException("잘못된 출력 경로 또는 심볼릭 링크입니다.");
        return p;
    }

    private static int requiredInt(JsonNode n, String key) {
        JsonNode value = n.get(key);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt())
            throw new IllegalArgumentException("필수 정수 누락 또는 범위 초과: " + key);
        return value.asInt();
    }

    private static String requiredText(JsonNode n, String key) {
        JsonNode v = n.get(key);
        if (v == null || v.isNull() || !v.isValueNode() || v.asText().isBlank())
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        return v.asText();
    }

    private static double requiredDouble(JsonNode n, String key) {
        JsonNode v = n.get(key);
        if (v == null || !v.isNumber()) throw new IllegalArgumentException("필수 숫자 누락: " + key);
        double d = v.asDouble();
        if (!Double.isFinite(d)) throw new IllegalArgumentException("유효하지 않은 숫자: " + key);
        return d;
    }

    static String safeMessage(Exception e) {
        String m = e.getMessage();
        return m == null ? e.getClass().getSimpleName() : m.replaceAll("[\\r\\n]+", " ");
    }
}
