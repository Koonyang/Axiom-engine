package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import com.sun.net.httpserver.HttpServer;

import static org.junit.jupiter.api.Assertions.*;

class PlaceholderTest {
    private static final ObjectMapper JSON = new ObjectMapper();


    private static JsonNode readMcpResponse(HttpResponse<String> response) throws Exception {
        String contentType = response.headers().firstValue("Content-Type").orElse("");
        if (contentType.toLowerCase(java.util.Locale.ROOT).startsWith("text/event-stream")) {
            String data = response.body().lines()
                .filter(line -> line.startsWith("data:"))
                .map(line -> line.substring("data:".length()).trim())
                .findFirst()
                .orElseThrow(() -> new AssertionError("SSE response did not contain a data event: " + response.body()));
            return JSON.readTree(data);
        }
        return JSON.readTree(response.body());
    }

    @Test
    void parsesQuotedCsvFieldsAndMultilineRecords() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-test-", ".csv");
        try {
            Files.writeString(csv,
                "name,score,note\n\"Ada, Lovelace\",10,\"first line\nsecond line\"\nBob,5,plain\n",
                StandardCharsets.UTF_8);
            JsonNode args = JSON.createObjectNode().put("file", csv.getFileName().toString());
            Method analyze = Main.class.getDeclaredMethod("analyze", JsonNode.class);
            analyze.setAccessible(true);
            JsonNode result = (JsonNode) analyze.invoke(null, args);
            assertEquals(2, result.path("rows").asInt());
            JsonNode score = result.path("numeric_columns").get(0);
            assertEquals("score", score.path("column").asText());
            assertEquals(7.5, score.path("mean").asDouble());
            assertTrue(result.path("output_file").asText().startsWith("data/output/"));
            assertEquals(1, result.path("output_rows").asInt());
            assertEquals("column", result.path("output_columns").get(0).asText());
            Path analysisOutput = Path.of(result.path("output_file").asText());
            try {
                String summary = Files.readString(analysisOutput, StandardCharsets.UTF_8);
                assertTrue(summary.contains("score,2,7.5,5.0,10.0"));
                JsonNode readArgs = JSON.createObjectNode().put("file", result.path("output_file").asText())
                    .put("offset", 0).put("limit", 10);
                Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
                read.setAccessible(true);
                JsonNode page = (JsonNode) read.invoke(null, readArgs);
                assertEquals("score", page.path("rows").get(0).get(0).asText());
            } finally {
                Files.deleteIfExists(analysisOutput);
            }
        } finally {
            Files.deleteIfExists(csv);
        }
    }

    @Test
    void filtersCsvWithoutBreakingQuotedCommas() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-filter-", ".csv");
        Path output = null;
        try {
            Files.writeString(csv, "name,score\n\"Ada, Lovelace\",10\nBob,5\n", StandardCharsets.UTF_8);
            JsonNode args = JSON.createObjectNode()
                .put("file", csv.getFileName().toString())
                .put("column", "score")
                .put("operator", "gt")
                .put("value", "7");
            Method filter = Main.class.getDeclaredMethod("filter", JsonNode.class);
            filter.setAccessible(true);
            JsonNode result = (JsonNode) filter.invoke(null, args);
            assertEquals(1, result.path("rows_kept").asInt());
            assertEquals(1, result.path("output_rows").asInt());
            assertEquals("name", result.path("output_columns").get(0).asText());
            output = Path.of(result.path("output_file").asText());
            String contents = Files.readString(output, StandardCharsets.UTF_8);
            assertTrue(contents.contains("\"Ada, Lovelace\""));
            assertFalse(contents.contains("Bob"));
        } finally {
            Files.deleteIfExists(csv);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void aggregatesCsvRowsByGroup() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-group-", ".csv");
        try {
            Files.writeString(csv,
                "team,score\nred,10\nblue,4\nred,6\nblue,8\n",
                StandardCharsets.UTF_8);
            JsonNode args = JSON.createObjectNode()
                .put("file", csv.getFileName().toString())
                .put("group_column", "team")
                .put("numeric_column", "score")
                .put("operation", "mean");
            Method aggregate = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
            aggregate.setAccessible(true);
            JsonNode result = (JsonNode) aggregate.invoke(null, args);
            assertEquals(4, result.path("rows_processed").asInt());
            assertEquals(2, result.path("group_count").asInt());
            assertEquals(8.0, result.path("groups").get(0).path("value").asDouble());
            assertEquals(6.0, result.path("groups").get(1).path("value").asDouble());
            assertTrue(result.path("output_file").asText().startsWith("data/output/"));
            assertEquals(2, result.path("output_rows").asInt());
            Path groupedOutput = Path.of(result.path("output_file").asText());
            try {
                String groupedCsv = Files.readString(groupedOutput, StandardCharsets.UTF_8);
                assertTrue(groupedCsv.contains("team,value"));
                assertTrue(groupedCsv.contains("red,8.0"));
                assertTrue(groupedCsv.contains("blue,6.0"));

                JsonNode readArgs = JSON.createObjectNode().put("file", result.path("output_file").asText())
                    .put("offset", 0).put("limit", 10);
                Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
                read.setAccessible(true);
                JsonNode readResult = (JsonNode) read.invoke(null, readArgs);
                assertEquals(2, readResult.path("returned").asInt());
                assertEquals("red", readResult.path("rows").get(0).get(0).asText());

                JsonNode filterArgs = JSON.createObjectNode().put("file", result.path("output_file").asText())
                    .put("column", "value").put("operator", ">=").put("value", "7");
                Method filter = Main.class.getDeclaredMethod("filter", JsonNode.class);
                filter.setAccessible(true);
                JsonNode filtered = (JsonNode) filter.invoke(null, filterArgs);
                assertEquals(1, filtered.path("rows_kept").asInt());
                Files.deleteIfExists(Path.of(filtered.path("output_file").asText()));
            } finally {
                Files.deleteIfExists(groupedOutput);
            }

            JsonNode countArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString())
                .put("group_column", "team")
                .put("operation", "count");
            JsonNode counts = (JsonNode) aggregate.invoke(null, countArgs);
            assertEquals(2, counts.path("groups").get(0).path("value").asInt());
            Files.deleteIfExists(Path.of(counts.path("output_file").asText()));
        } finally {
            Files.deleteIfExists(csv);
        }
    }

    @Test
    void groupDatasetSupportsMultipleAggregationsInSinglePass() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-multi-group-", ".csv");
        try {
            Files.writeString(csv,
                "department,salary\nIT,4000\nHR,3000\nIT,5000\nHR,3500\nSales,4500\nIT,6000\n",
                StandardCharsets.UTF_8);
            ObjectNode args = JSON.createObjectNode()
                .put("file", csv.getFileName().toString())
                .put("group_column", "department");
            ArrayNode aggregations = args.putArray("aggregations");
            aggregations.addObject().put("operation", "count");
            for (String operation : List.of("sum", "mean", "min", "max")) {
                aggregations.addObject().put("operation", operation).put("numeric_column", "salary");
            }

            Method aggregate = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
            aggregate.setAccessible(true);
            JsonNode result = (JsonNode) aggregate.invoke(null, args);
            assertEquals(6, result.path("rows_processed").asInt());
            assertEquals(3, result.path("group_count").asInt());
            assertEquals(5, result.path("aggregations").size());

            JsonNode it = result.path("groups").get(0);
            assertEquals("IT", it.path("group").asText());
            assertEquals(3, it.path("count").asInt());
            assertEquals(15000.0, it.path("salary_sum").asDouble());
            assertEquals(5000.0, it.path("salary_mean").asDouble());
            assertEquals(4000.0, it.path("salary_min").asDouble());
            assertEquals(6000.0, it.path("salary_max").asDouble());

            JsonNode hr = result.path("groups").get(1);
            assertEquals(2, hr.path("count").asInt());
            assertEquals(6500.0, hr.path("salary_sum").asDouble());
            assertEquals(3250.0, hr.path("salary_mean").asDouble());
            assertEquals(3000.0, hr.path("salary_min").asDouble());
            assertEquals(3500.0, hr.path("salary_max").asDouble());

            JsonNode sales = result.path("groups").get(2);
            assertEquals(1, sales.path("count").asInt());
            assertEquals(4500.0, sales.path("salary_sum").asDouble());
            assertEquals(4500.0, sales.path("salary_mean").asDouble());
            assertEquals(4500.0, sales.path("salary_min").asDouble());
            assertEquals(4500.0, sales.path("salary_max").asDouble());

            Path output = Path.of(result.path("output_file").asText());
            try {
                String csvOutput = Files.readString(output, StandardCharsets.UTF_8);
                assertTrue(csvOutput.startsWith("department,count,salary_sum,salary_mean,salary_min,salary_max"));
                assertTrue(csvOutput.contains("IT,3,15000.0,5000.0,4000.0,6000.0"));
                JsonNode readArgs = JSON.createObjectNode().put("file", result.path("output_file").asText())
                    .put("offset", 0).put("limit", 10);
                Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
                read.setAccessible(true);
                JsonNode readResult = (JsonNode) read.invoke(null, readArgs);
                assertEquals(3, readResult.path("returned").asInt());
                assertEquals("department", readResult.path("columns").get(0).asText());
            } finally {
                Files.deleteIfExists(output);
            }
        } finally {
            Files.deleteIfExists(csv);
        }
    }

    @Test
    void readsCsvInBoundedPages() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-page-", ".csv");
        try {
            Files.writeString(csv, "id,name\n1,Ada\n2,Bob\n3,Lin\n", StandardCharsets.UTF_8);
            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            JsonNode firstArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 0).put("limit", 2);
            JsonNode first = (JsonNode) read.invoke(null, firstArgs);
            assertEquals(2, first.path("returned").asInt());
            assertTrue(first.path("has_more").asBoolean());
            assertEquals("Ada", first.path("rows").get(0).get(1).asText());
            assertEquals(2, first.path("next_offset").asInt());

            JsonNode secondArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 2).put("limit", 2);
            JsonNode second = (JsonNode) read.invoke(null, secondArgs);
            assertEquals(1, second.path("returned").asInt());
            assertFalse(second.path("has_more").asBoolean());
            assertEquals("Lin", second.path("rows").get(0).get(1).asText());

            JsonNode invalidArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 0).put("limit", 501);
            assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> read.invoke(null, invalidArgs));
        } finally {
            Files.deleteIfExists(csv);
        }
    }


    @Test
    void readsIndexedCsvPagesWithQuotedNewlinesAndEscapedQuotes() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-indexed-page-", ".csv");
        try {
            Files.writeString(csv,
                "id,note\r\n1,first\r\n\r\n2,\"two lines\ninside\"\r\n3,\"say \"\"hi\"\"\"\r\n4,끝\r\n",
                StandardCharsets.UTF_8);
            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            JsonNode secondArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 1).put("limit", 2);
            JsonNode second = (JsonNode) read.invoke(null, secondArgs);
            assertEquals(2, second.path("returned").asInt());
            assertFalse(second.path("index_cache_hit").asBoolean());
            assertTrue(second.path("index_build_ms").asDouble() >= 0.0);
            assertTrue(second.path("page_read_ms").asDouble() >= 0.0);
            assertEquals("two lines\ninside", second.path("rows").get(0).get(1).asText());
            assertEquals("say \"hi\"", second.path("rows").get(1).get(1).asText());
            assertTrue(second.path("has_more").asBoolean());
            assertEquals(4, second.path("total_rows").asInt());
            JsonNode lastArgs = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 3).put("limit", 2);
            JsonNode last = (JsonNode) read.invoke(null, lastArgs);
            assertTrue(last.path("index_cache_hit").asBoolean());
            assertEquals(0.0, last.path("index_build_ms").asDouble());
            assertTrue(last.path("page_read_ms").asDouble() >= 0.0);
            assertEquals("끝", last.path("rows").get(0).get(1).asText());
            assertFalse(last.path("has_more").asBoolean());
        } finally {
            Files.deleteIfExists(csv);
        }
    }

    @Test
    void invalidatesCsvPageIndexWhenFileChanges() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-index-invalidation-", ".csv");
        try {
            Files.writeString(csv, "id,name\n1,Ada\n2,Bob\n", StandardCharsets.UTF_8);
            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            JsonNode args = JSON.createObjectNode()
                .put("file", csv.getFileName().toString()).put("offset", 1).put("limit", 2);
            JsonNode first = (JsonNode) read.invoke(null, args);
            assertEquals("Bob", first.path("rows").get(0).get(1).asText());
            Thread.sleep(5);
            Files.writeString(csv, "id,name\n1,Ada\n2,Bea\n3,Cal\n", StandardCharsets.UTF_8);
            JsonNode changed = (JsonNode) read.invoke(null, args);
            assertEquals("Bea", changed.path("rows").get(0).get(1).asText());
            assertEquals(3, changed.path("total_rows").asInt());
        } finally {
            Files.deleteIfExists(csv);
        }
    }

    @Test
    void sortsCsvNumericallyWithoutChangingSource() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-sort-", ".csv");
        Path output = null;
        String original = "name,score\nAda,10\nBob,2\nLin,30\n";
        try {
            Files.writeString(csv, original, StandardCharsets.UTF_8);
            JsonNode args = JSON.createObjectNode().put("file", csv.getFileName().toString())
                .put("column", "score").put("sort_type", "numeric").put("order", "asc");
            Method sort = Main.class.getDeclaredMethod("sortDataset", JsonNode.class);
            sort.setAccessible(true);
            JsonNode result = (JsonNode) sort.invoke(null, args);
            assertEquals(3, result.path("rows_sorted").asInt());
            assertEquals(3, result.path("output_rows").asInt());
            assertEquals("name", result.path("output_columns").get(0).asText());
            output = Path.of(result.path("output_file").asText());
            assertEquals(original, Files.readString(csv, StandardCharsets.UTF_8));
            try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                 var parser = org.apache.commons.csv.CSVFormat.DEFAULT.builder()
                     .setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                var records = parser.getRecords();
                assertEquals("2", records.get(0).get("score"));
                assertEquals("10", records.get(1).get("score"));
                assertEquals("30", records.get(2).get("score"));
            }
        } finally {
            Files.deleteIfExists(csv);
            if (output != null) Files.deleteIfExists(output);
        }
    }


    @Test
    void chainsSortAndTransformFromGeneratedOutputFiles() throws Exception {
        Path inputDir = Path.of("data/input");
        Files.createDirectories(inputDir);
        Path csv = Files.createTempFile(inputDir, "csv-chain-", ".csv");
        Path sorted = null;
        Path copied = null;
        try {
            Files.writeString(csv, "name,score\nAda,10\nBob,2\n", StandardCharsets.UTF_8);
            JsonNode sortArgs = JSON.createObjectNode().put("file", csv.getFileName().toString())
                .put("column", "score").put("sort_type", "numeric").put("order", "desc");
            Method sort = Main.class.getDeclaredMethod("sortDataset", JsonNode.class);
            sort.setAccessible(true);
            JsonNode sortedResult = (JsonNode) sort.invoke(null, sortArgs);
            sorted = Path.of(sortedResult.path("output_file").asText());

            JsonNode transformArgs = JSON.createObjectNode().put("file", sortedResult.path("output_file").asText())
                .put("output", "chain-copy-" + System.nanoTime() + ".csv");
            Method transform = Main.class.getDeclaredMethod("transform", JsonNode.class);
            transform.setAccessible(true);
            JsonNode copiedResult = (JsonNode) transform.invoke(null, transformArgs);
            copied = Path.of(copiedResult.path("output_file").asText());
            assertEquals(2, copiedResult.path("output_rows").asInt());
            assertEquals("name", copiedResult.path("output_columns").get(0).asText());
            assertEquals(Files.readString(sorted, StandardCharsets.UTF_8),
                Files.readString(copied, StandardCharsets.UTF_8));
        } finally {
            Files.deleteIfExists(csv);
            if (sorted != null) Files.deleteIfExists(sorted);
            if (copied != null) Files.deleteIfExists(copied);
        }
    }

    @Test
    void submitsNamedToolAsBackgroundTask() throws Exception {
        JsonNode args = JSON.createObjectNode()
            .put("tool_name", "calculate")
            .set("arguments", JSON.createObjectNode()
                .put("operation", "add").put("a", 19).put("b", 23));
        Method submit = Main.class.getDeclaredMethod("submit", JsonNode.class);
        submit.setAccessible(true);
        JsonNode submitted = (JsonNode) submit.invoke(null, args);
        String taskId = submitted.path("task_id").asText();
        JsonNode taskArgs = JSON.createObjectNode().put("task_id", taskId);
        Method status = Main.class.getDeclaredMethod("taskStatus", JsonNode.class);
        status.setAccessible(true);
        long deadline = System.currentTimeMillis() + 3000;
        while (!"completed".equals(((JsonNode) status.invoke(null, taskArgs)).path("status").asText())
                && System.currentTimeMillis() < deadline) Thread.sleep(10);
        Method result = Main.class.getDeclaredMethod("taskResult", JsonNode.class);
        result.setAccessible(true);
        assertEquals(42.0, ((JsonNode) result.invoke(null, taskArgs))
            .path("result").path("result").asDouble());
        Method acknowledge = Main.class.getDeclaredMethod("acknowledge", JsonNode.class);
        acknowledge.setAccessible(true);
        acknowledge.invoke(null, taskArgs);
    }

    @Test
    void cancelTaskInterruptsRunningWorkAndReportsRequest() throws Exception {
        var started = new java.util.concurrent.CountDownLatch(1);
        var interrupted = new java.util.concurrent.CountDownLatch(1);
        var future = new java.util.concurrent.FutureTask<JsonNode>(() -> {
            started.countDown();
            try {
                new java.util.concurrent.CountDownLatch(1).await();
            } catch (InterruptedException cancellation) {
                interrupted.countDown();
                throw cancellation;
            }
            return JSON.createObjectNode().put("success", true);
        });
        var tasksField = Main.class.getDeclaredField("TASKS");
        tasksField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, java.util.concurrent.Future<JsonNode>> tasks = (Map<String, java.util.concurrent.Future<JsonNode>>) tasksField.get(null);
        String taskId = "cancel-test-" + java.util.UUID.randomUUID();
        tasks.put(taskId, future);
        Thread worker = new Thread(future, "axiom-cancel-test");
        try {
            worker.start();
            assertTrue(started.await(2, java.util.concurrent.TimeUnit.SECONDS));
            Method cancel = Main.class.getDeclaredMethod("cancel", JsonNode.class);
            cancel.setAccessible(true);
            JsonNode response = (JsonNode) cancel.invoke(null,
                JSON.createObjectNode().put("task_id", taskId));
            assertTrue(response.path("cancelled").asBoolean());
            assertEquals("cancellation_requested", response.path("status").asText());
            assertTrue(interrupted.await(2, java.util.concurrent.TimeUnit.SECONDS));
            Method status = Main.class.getDeclaredMethod("taskStatus", JsonNode.class);
            status.setAccessible(true);
            assertEquals("cancelled", ((JsonNode) status.invoke(null,
                JSON.createObjectNode().put("task_id", taskId))).path("status").asText());
        } finally {
            future.cancel(true);
            tasks.remove(taskId, future);
            worker.join(2000);
        }
    }

    @Test
    void cancelTaskExplainsWhenWorkAlreadyCompleted() throws Exception {
        var future = new java.util.concurrent.FutureTask<JsonNode>(
            () -> JSON.createObjectNode().put("success", true));
        future.run();
        var tasksField = Main.class.getDeclaredField("TASKS");
        tasksField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, java.util.concurrent.Future<JsonNode>> tasks = (Map<String, java.util.concurrent.Future<JsonNode>>) tasksField.get(null);
        String taskId = "completed-cancel-test-" + java.util.UUID.randomUUID();
        tasks.put(taskId, future);
        try {
            Method cancel = Main.class.getDeclaredMethod("cancel", JsonNode.class);
            cancel.setAccessible(true);
            JsonNode response = (JsonNode) cancel.invoke(null,
                JSON.createObjectNode().put("task_id", taskId));
            assertFalse(response.path("cancelled").asBoolean());
            assertEquals("already_completed", response.path("status").asText());
        } finally {
            tasks.remove(taskId, future);
        }
    }

    @Test
    void detectsInterruptedBackgroundWork() throws Exception {
        Method check = Main.class.getDeclaredMethod("checkCancellation");
        check.setAccessible(true);
        Thread.currentThread().interrupt();
        try {
            var error = assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> check.invoke(null));
            assertTrue(error.getCause() instanceof java.util.concurrent.CancellationException);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void boundsSandboxOutputWhileDrainingStream() throws Exception {
        byte[] bytes = new byte[100_000];
        Arrays.fill(bytes, (byte) 'x');
        Method read = Main.class.getDeclaredMethod("readBoundedStream", InputStream.class, int.class);
        read.setAccessible(true);
        String output = (String) read.invoke(null, new ByteArrayInputStream(bytes), 1024);
        assertTrue(output.startsWith("x".repeat(1024)));
        assertTrue(output.endsWith("[output truncated]"));
        assertTrue(output.length() < 1100);
    }

    @Test
    void servesAuthenticatedStreamableMcpOverHttp() throws Exception {
        org.eclipse.jetty.server.Server server = McpSdkRuntime.createHttpServer("test-secret", 0);
        server.start();
        try {
            int port = ((org.eclipse.jetty.server.ServerConnector) server.getConnectors()[0]).getLocalPort();
            URI endpoint = URI.create("http://127.0.0.1:" + port + "/mcp");
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, health.statusCode());
            assertEquals("ok", health.body());

            String initializePayload = """
                {"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"axiom-test","version":"1.0"}}}
                """;
            HttpRequest unauthorized = HttpRequest.newBuilder(endpoint)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(initializePayload)).build();
            assertEquals(401, client.send(unauthorized, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest initialize = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer test-secret")
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(initializePayload)).build();
            HttpResponse<String> initialized = client.send(initialize, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, initialized.statusCode());
            assertEquals("axiom-engine", readMcpResponse(initialized)
                .path("result").path("serverInfo").path("name").asText());
            String sessionId = initialized.headers().firstValue("Mcp-Session-Id").orElseThrow();

            HttpRequest initializedNotification = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer test-secret")
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Mcp-Session-Id", sessionId)
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"))
                .build();
            assertEquals(202, client.send(initializedNotification, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest listTools = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer test-secret")
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Mcp-Session-Id", sessionId)
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}"))
                .build();
            HttpResponse<String> tools = client.send(listTools, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, tools.statusCode());
            assertTrue(readMcpResponse(tools).path("result").path("tools").size() >= 17);

            HttpRequest calculate = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer test-secret")
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Mcp-Session-Id", sessionId)
                .POST(HttpRequest.BodyPublishers.ofString("""
                    {"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"calculate","arguments":{"operation":"multiply","a":6,"b":7}}}
                    """))
                .build();
            HttpResponse<String> calculated = client.send(calculate, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, calculated.statusCode());
            String resultText = readMcpResponse(calculated)
                .path("result").path("content").get(0).path("text").asText();
            assertEquals(42.0, JSON.readTree(resultText).path("result").asDouble());
        } finally {
            server.stop();
        }
    }
    @Test
    void keepsTaskResultUntilAcknowledgedThenDeletesIt() throws Exception {
        JsonNode args = JSON.createObjectNode()
            .put("operation", "multiply").put("a", 6).put("b", 7);
        Method submit = Main.class.getDeclaredMethod("submit", JsonNode.class);
        submit.setAccessible(true);
        JsonNode submitted = (JsonNode) submit.invoke(null, args);
        String taskId = submitted.path("task_id").asText();
        JsonNode taskArgs = JSON.createObjectNode().put("task_id", taskId);
        Method status = Main.class.getDeclaredMethod("taskStatus", JsonNode.class);
        status.setAccessible(true);
        long deadline = System.currentTimeMillis() + 3000;
        while (!"completed".equals(((JsonNode) status.invoke(null, taskArgs)).path("status").asText())
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        Method result = Main.class.getDeclaredMethod("taskResult", JsonNode.class);
        result.setAccessible(true);
        assertEquals(42.0, ((JsonNode) result.invoke(null, taskArgs)).path("result").path("result").asDouble());
        assertEquals(42.0, ((JsonNode) result.invoke(null, taskArgs)).path("result").path("result").asDouble());

        Method acknowledge = Main.class.getDeclaredMethod("acknowledge", JsonNode.class);
        acknowledge.setAccessible(true);
        assertTrue(((JsonNode) acknowledge.invoke(null, taskArgs)).path("acknowledged").asBoolean());
        var tasksField = Main.class.getDeclaredField("TASKS");
        tasksField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, ?> tasks = (Map<String, ?>) tasksField.get(null);
        assertFalse(tasks.containsKey(taskId));
    }


    @Test
    void sandboxWorkerHealthAndAuthenticationAreEnforced() throws Exception {
        String token = "worker-test-token-that-is-at-least-32-chars";
        HttpServer server = SandboxWorker.createServer(token, 0);
        server.start();
        try {
            int port = server.getAddress().getPort();
            HttpClient client = HttpClient.newHttpClient();
            URI base = URI.create("http://127.0.0.1:" + port);
            HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(base.resolve("/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, health.statusCode());
            assertEquals("ok", health.body());

            ObjectNode requestBody = JSON.createObjectNode().put("language", "java").put("code", "public class Main {}").put("timeout_seconds", 1);
            String body = JSON.writeValueAsString(requestBody);
            HttpRequest unauthorized = HttpRequest.newBuilder(base.resolve("/execute"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
            assertEquals(401, client.send(unauthorized, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest wrongMethod = HttpRequest.newBuilder(base.resolve("/execute"))
                .header("Authorization", "Bearer " + token)
                .GET().build();
            assertEquals(405, client.send(wrongMethod, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest invalidLanguage = HttpRequest.newBuilder(base.resolve("/execute"))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.replace("java", "python"))).build();
            assertEquals(400, client.send(invalidLanguage, HttpResponse.BodyHandlers.ofString()).statusCode());

            ObjectNode nonTextCode = JSON.createObjectNode().put("language", "java")
                .put("code", 123).put("timeout_seconds", 1);
            HttpRequest invalidCodeType = HttpRequest.newBuilder(base.resolve("/execute"))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(nonTextCode))).build();
            assertEquals(400, client.send(invalidCodeType, HttpResponse.BodyHandlers.ofString()).statusCode());

            ObjectNode fractionalTimeout = JSON.createObjectNode().put("language", "java")
                .put("code", "class Main {}").put("timeout_seconds", 1.5);
            HttpRequest invalidTimeoutType = HttpRequest.newBuilder(base.resolve("/execute"))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(fractionalTimeout))).build();
            assertEquals(400, client.send(invalidTimeoutType, HttpResponse.BodyHandlers.ofString()).statusCode());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sandboxWorkerRejectsWrongContentTypeMalformedJsonAndOversizedBody() throws Exception {
        String token = "worker-test-token-that-is-at-least-32-chars";
        HttpServer server = SandboxWorker.createServer(token, 0);
        server.start();
        try {
            URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/execute");
            HttpClient client = HttpClient.newHttpClient();

            HttpRequest wrongType = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("{}")).build();
            assertEquals(415, client.send(wrongType, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest malformed = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{")).build();
            assertEquals(400, client.send(malformed, HttpResponse.BodyHandlers.ofString()).statusCode());

            HttpRequest oversized = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("x".repeat(400 * 1024 + 1))).build();
            assertEquals(413, client.send(oversized, HttpResponse.BodyHandlers.ofString()).statusCode());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void mainForwardsAuthenticatedRequestsToSandboxWorkerAndHandlesFailures() throws Exception {
        String token = "worker-integration-test-token-at-least-32";
        HttpServer worker = HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        worker.createContext("/execute", exchange -> {
            try {
                assertEquals("Bearer " + token, exchange.getRequestHeaders().getFirst("Authorization"));
                JsonNode request = JSON.readTree(exchange.getRequestBody());
                assertEquals("java", request.path("language").asText());
                assertEquals("public class Main {}", request.path("code").asText());
                byte[] response = "{\"success\":true,\"stdout\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally { exchange.close(); }
        });
        worker.start();
        try {
            URI endpoint = URI.create("http://127.0.0.1:" + worker.getAddress().getPort() + "/execute");
            ObjectNode payload = JSON.createObjectNode().put("language", "java")
                .put("code", "public class Main {}").put("timeout_seconds", 1);
            ObjectNode result = Main.sendSandboxRequest(endpoint, token, payload, 1);
            assertTrue(result.path("success").asBoolean());
            assertEquals("ok", result.path("stdout").asText());
        } finally { worker.stop(0); }

        HttpServer unavailableStatus = HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        unavailableStatus.createContext("/execute", exchange -> {
            try { exchange.sendResponseHeaders(503, -1); } finally { exchange.close(); }
        });
        unavailableStatus.start();
        try {
            URI endpoint = URI.create("http://127.0.0.1:" + unavailableStatus.getAddress().getPort() + "/execute");
            ObjectNode payload = JSON.createObjectNode().put("language", "java").put("code", "class Main {}");
            IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> Main.sendSandboxRequest(endpoint, token, payload, 1));
            assertTrue(error.getMessage().contains("HTTP 503"));
        } finally { unavailableStatus.stop(0); }

        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            URI closedEndpoint = URI.create("http://127.0.0.1:" + socket.getLocalPort() + "/execute");
            socket.close();
            ObjectNode payload = JSON.createObjectNode().put("language", "java").put("code", "class Main {}");
            IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> Main.sendSandboxRequest(closedEndpoint, token, payload, 1));
            assertTrue(error.getMessage().contains("연결할 수 없습니다"));
        }
    }

    @Test
    void sandboxWorkerReturnsServiceUnavailableWhenExecutionQueueIsFull() throws Exception {
        String token = "worker-saturation-test-token-at-least-32";
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(2);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        HttpServer server = SandboxWorker.createServer(token, 0, (code, timeout) -> {
            started.countDown();
            release.await(5, java.util.concurrent.TimeUnit.SECONDS);
            return JSON.createObjectNode().put("success", true).put("stdout", "ok");
        });
        server.start();
        var client = HttpClient.newHttpClient();
        URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/execute");
        String body = JSON.writeValueAsString(JSON.createObjectNode()
            .put("language", "java").put("code", "class Main {}").put("timeout_seconds", 1));
        java.util.List<java.util.concurrent.CompletableFuture<HttpResponse<String>>> requests = new java.util.ArrayList<>();
        try {
            for (int i = 0; i < 11; i++) {
                HttpRequest request = HttpRequest.newBuilder(endpoint)
                    .header("Authorization", "Bearer " + token)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body)).build();
                requests.add(client.sendAsync(request, HttpResponse.BodyHandlers.ofString()));
            }
            assertTrue(started.await(3, java.util.concurrent.TimeUnit.SECONDS));
            Thread.sleep(300);
            release.countDown();
            java.util.List<HttpResponse<String>> responses = requests.stream()
                .map(java.util.concurrent.CompletableFuture::join).toList();
            assertTrue(responses.stream().anyMatch(response -> response.statusCode() == 503),
                "At least one request should be rejected when the 2+8 execution capacity is full.");
            assertTrue(responses.stream().anyMatch(response -> response.statusCode() == 200));
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void sandboxWorkerTimesOutAndInterruptsCancelledExecution() throws Exception {
        String token = "worker-timeout-test-token-at-least-32-chars";
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch interrupted = new java.util.concurrent.CountDownLatch(1);
        HttpServer server = SandboxWorker.createServer(token, 0, (code, timeout) -> {
            started.countDown();
            try {
                new java.util.concurrent.CountDownLatch(1).await();
            } catch (InterruptedException cancellation) {
                interrupted.countDown();
                throw cancellation;
            }
            return JSON.createObjectNode().put("success", true);
        });
        server.start();
        try {
            URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/execute");
            String body = JSON.writeValueAsString(JSON.createObjectNode()
                .put("language", "java").put("code", "class Main {}").put("timeout_seconds", 1));
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                request, HttpResponse.BodyHandlers.ofString());
            assertTrue(started.await(1, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(504, response.statusCode());
            assertTrue(interrupted.await(2, java.util.concurrent.TimeUnit.SECONDS),
                "Timed-out request should interrupt its execution task.");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sandboxWorkerShutsDownExecutorsWhenServerStops() throws Exception {
        String token = "worker-lifecycle-test-token-at-least-32";
        HttpServer server = SandboxWorker.createServer(token, 0);
        assertInstanceOf(SandboxWorker.ManagedHttpServer.class, server);
        server.start();
        server.stop(0);
        assertTrue(((SandboxWorker.ManagedHttpServer) server)
            .awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS));
    }

    @Test
    void sandboxWorkerRejectsWeakTokens() {
        assertThrows(IllegalArgumentException.class, () -> SandboxWorker.createServer("weak", 0));
    }

}
