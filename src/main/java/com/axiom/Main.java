package com.axiom;

import static com.axiom.CsvFilterSupport.matches;

import static com.axiom.GroupAggregationSupport.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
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
    static final ObjectMapper JSON = new ObjectMapper();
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
    /** Which kind of caller made each task; others are told the task does not exist. */
    private static final Map<String, Caller> TASK_OWNERS = new ConcurrentHashMap<>();
    private static final VaultSupport VAULT = new VaultSupport(new VaultSupport.S3Store(), java.time.Clock.systemUTC());
    private static final Map<String, Long> TASK_COMPLETED_AT = new ConcurrentHashMap<>();
    static final Path ROOT = Paths.get("").toAbsolutePath().normalize();
    static final Path INPUT = ROOT.resolve("data/input").normalize();
    static final Path OUTPUT = ROOT.resolve("data/output").normalize();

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
        return ToolSchemas.toolsList();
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
        return callToolText(name, arguments, Caller.FULL);
    }

    /** Every tool call passes through here, so this is where access is decided. */
    static String callToolText(String name, Map<String, Object> arguments, Caller caller) throws Exception {
        JsonNode a = JSON.valueToTree(arguments == null ? Map.of() : arguments);
        caller.requireAllowed(name, a.path("tool_name").asText(""));
        if (Caller.isVaultTool(name)) return JSON.writeValueAsString(VAULT.call(name, a, caller.space()));
        if (a.hasNonNull("task_id") && TASKS.containsKey(a.path("task_id").asText())
                && !caller.equals(TASK_OWNERS.get(a.path("task_id").asText()))) {
            throw new IllegalArgumentException("작업을 찾을 수 없습니다.");
        }
        JsonNode wrapped = callTool(name, a);
        if (name.equals("submit_batch")) {
            TASK_OWNERS.keySet().retainAll(TASKS.keySet());
            TASK_OWNERS.put(JSON.readTree(wrapped.path("content").path(0).path("text").asText()).path("task_id").asText(), caller);
        }
        JsonNode content = wrapped.path("content");
        if (!content.isArray() || content.isEmpty()) {
            return JSON.writeValueAsString(wrapped);
        }
        return content.get(0).path("text").asText(JSON.writeValueAsString(wrapped));
    }

    private static ObjectNode benchmarkDataset(JsonNode a) throws IOException {
        return BenchmarkDatasetSupport.run(a);
    }

    static boolean isSortedCsv(Path file, String column, String sortType, String order) throws IOException {
        return SortValidationSupport.isSortedCsv(file, column, sortType, order, Main::checkCancellation);
    }

    static boolean isStableNumericCsv(Path file, String keyColumn, String sequenceColumn,
                                               String order) throws IOException {
        return SortValidationSupport.isStableNumericCsv(file, keyColumn, sequenceColumn, order, Main::checkCancellation);
    }

    static long usedHeap() {
        return HeapMemorySupport.usedHeap();
    }

    static long heapPoolPeakSum() {
        return HeapMemorySupport.heapPoolPeakSum();
    }

    static long inMemorySortBudgetBytes() {
        return HeapMemorySupport.inMemorySortBudgetBytes();
    }

    static long calculateInMemorySortBudgetBytes(long maxHeap, long usedHeapBytes) {
        return HeapMemorySupport.calculateInMemorySortBudgetBytes(maxHeap, usedHeapBytes);
    }

    private static ObjectNode executeCode(JsonNode a) throws Exception {
        return SandboxExecutionSupport.execute(a, JSON);
    }

    static ObjectNode sendSandboxRequest(java.net.URI endpoint, String workerToken, ObjectNode payload, int timeout) throws Exception {
        return SandboxExecutionSupport.sendSandboxRequest(endpoint, workerToken, payload, timeout, JSON);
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

    static void checkCancellation() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("작업이 취소되었습니다.");
        }
    }

    private static ObjectNode calculate(JsonNode a) {
        return ComputationSupport.calculate(requiredText(a, "operation"),
            requiredDouble(a, "a"), requiredDouble(a, "b"), JSON);
    }

    private static ObjectNode matrix(JsonNode a) {
        return ComputationSupport.multiply(a.path("matrix_a"), a.path("matrix_b"), JSON, Main::checkCancellation);
    }

    private static double[][] readMatrix(JsonNode n) {
        return ComputationSupport.readMatrix(n);
    }

    private static ObjectNode importDatasetFromUrl(JsonNode a) throws IOException {
        return GitHubRawImportSupport.importDataset(a, JSON, MAX_CSV_BYTES, Main::uploadDataset);
    }

    private static ObjectNode uploadDataset(JsonNode a) throws IOException {
        return DatasetUploadSupport.upload(a, INPUT, MAX_CSV_BYTES, JSON, Main::validateCsvHeaders);
    }

    private static ObjectNode deleteDataset(JsonNode a) throws IOException {
        return DatasetDeleteSupport.deleteInput(a, Main::inputFile, JSON);
    }

    private static ObjectNode deleteOutputDataset(JsonNode a) throws IOException {
        return DatasetDeleteSupport.deleteOutput(a, Main::readableDatasetFile, JSON);
    }

    private static boolean mayBeNumeric(String value) {
        if (value == null || value.isEmpty()) return false;
        char first = value.charAt(0);
        return (first >= '0' && first <= '9') || first == '+' || first == '-' || first == '.';
    }

    static ObjectNode analyze(JsonNode a) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        return AnalyzeDatasetSupport.analyze(input, ROOT, JSON, Main::outputFile,
            Main::checkCancellation, Main::validateCsvHeaders);
    }

    static ObjectNode groupDataset(JsonNode a) throws IOException {
        Path file = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(file);
        return GroupDatasetSupport.groupDataset(a, file, ROOT, JSON, Main::outputFile,
            Main::validateCsvHeaders, Main::checkCancellation);
    }







    static ObjectNode readDatasetChunk(JsonNode a) throws IOException {
        Path file = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(file);
        return DatasetReadSupport.readChunk(file, a, JSON, Main::checkCancellation, Main::validateCsvHeaders);
    }

    static ObjectNode filter(JsonNode a) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        return FilterDatasetSupport.filter(a, input, ROOT, JSON, Main::outputFile,
            Main::checkCancellation, Main::validateCsvHeaders);
    }

    private static final int SORT_CHUNK_ROWS = SortConfigurationSupport.CHUNK_ROWS;
    private static final long SORT_CHUNK_MEMORY_BUDGET_BYTES_DEFAULT = SortConfigurationSupport.DEFAULT_MEMORY_BUDGET_BYTES;
    private static final long SORT_CHUNK_MEMORY_BUDGET_BYTES_MAX = SortConfigurationSupport.MAX_MEMORY_BUDGET_BYTES;

    static long sortChunkMemoryBudgetBytes(JsonNode args) {
        return SortConfigurationSupport.memoryBudgetBytes(args);
    }


    

    static ObjectNode pipelineDataset(JsonNode a) throws IOException {
        return PipelineDatasetSupport.pipelineDataset(a);
    }


    static ObjectNode sortDataset(JsonNode a) throws IOException {
        return SortDatasetSupport.sortDataset(a);
    }


    static double parseFiniteSortNumber(String raw) {
        return SortValueSupport.parseFiniteNumber(raw);
    }

    static int compareSortValues(String left, String right, String sortType, String order) {
        return SortValueSupport.compare(left, right, sortType, order);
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

    static void requireCsvSize(Path file) throws IOException {
        CsvInputValidationSupport.requireSize(file, MAX_CSV_BYTES);
    }

    static void validateCsvHeaders(List<String> headers) {
        CsvInputValidationSupport.validateHeaders(headers, MAX_CSV_COLUMNS);
    }


    private static ObjectNode addColumnDataset(JsonNode a) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        Path output = outputFile("column-" + UUID.randomUUID() + ".csv");
        return AddColumnSupport.addColumn(a, input, output, ROOT, JSON, MAX_CSV_COLUMNS,
            Main::checkCancellation, Main::validateCsvHeaders);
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
        return TransformFileSupport.transform(a, in, out, ROOT, JSON,
            Main::checkCancellation, Main::validateCsvHeaders);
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

    private static synchronized ObjectNode submit(JsonNode a) {
        return TaskExecutionSupport.submit(a, JSON, JOBS, TASKS, TASK_COMPLETED_AT,
                MAX_TRACKED_TASKS, TASK_RESULT_TTL_MS, Main::runAsyncTool);
    }

    private static ObjectNode taskStatus(JsonNode a) {
        return TaskExecutionSupport.taskStatus(a, JSON, TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    private static ObjectNode taskResult(JsonNode a) throws Exception {
        return TaskExecutionSupport.taskResult(a, JSON, TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    private static ObjectNode acknowledge(JsonNode a) {
        return TaskExecutionSupport.acknowledge(a, JSON, TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    private static void cleanupExpiredTasks() {
        TaskExecutionSupport.cleanupExpiredTasks(TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    private static ObjectNode cancel(JsonNode a) {
        return TaskExecutionSupport.cancel(a, JSON, TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    private static Future<JsonNode> task(JsonNode a) {
        return TaskExecutionSupport.task(a, TASKS, TASK_COMPLETED_AT, TASK_RESULT_TTL_MS);
    }

    static Path readableDatasetFile(String name) {
        return DatasetPathSupport.readableDatasetFile(name, INPUT, OUTPUT);
    }

    private static Path inputFile(String name) {
        return DatasetPathSupport.inputFile(name, INPUT);
    }

    static Path outputFile(String name) throws IOException {
        return DatasetPathSupport.outputFile(name, OUTPUT);
    }

    // Compatibility wrappers keep existing tool implementations stable.
    private static int requiredInt(JsonNode n, String key) {
        return ToolArgumentSupport.requiredInt(n, key);
    }

    static String requiredText(JsonNode n, String key) {
        return ToolArgumentSupport.requiredText(n, key);
    }

    private static double requiredDouble(JsonNode n, String key) {
        return ToolArgumentSupport.requiredDouble(n, key);
    }

    static String safeMessage(Exception e) {
        String m = e.getMessage();
        return m == null ? e.getClass().getSimpleName() : m.replaceAll("[\\r\\n]+", " ");
    }
}
