package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;

/** Coordinates submission and lifecycle operations for asynchronous tool tasks. */
final class TaskExecutionSupport {
    @FunctionalInterface
    interface AsyncToolRunner {
        JsonNode run(String name, JsonNode arguments) throws Exception;
    }

    private TaskExecutionSupport() {}

    static ObjectNode submit(JsonNode a, ObjectMapper json, ThreadPoolExecutor jobs,
            Map<String, Future<JsonNode>> tasks, Map<String, Long> completedAt,
            int maxTrackedTasks, long resultTtlMs, AsyncToolRunner runner) {
        cleanupExpiredTasks(tasks, completedAt, resultTtlMs);
        if (tasks.size() >= maxTrackedTasks) {
            throw new IllegalStateException("작업 기록이 가득 찼습니다. 완료된 작업을 정리한 뒤 다시 시도하세요.");
        }
        String id = UUID.randomUUID().toString();
        Future<JsonNode> future;
        try {
            String toolName = a.path("tool_name").asText("calculate");
            JsonNode arguments = a.has("arguments") ? a.path("arguments").deepCopy() : a.deepCopy();
            if (!Set.of("calculate", "matrix_operation", "analyze_dataset", "group_dataset",
                    "read_dataset_chunk", "sort_dataset", "filter_dataset", "transform_file", "add_column_dataset",
                    "routine_suggest", "memory_tidy").contains(toolName)) {
                throw new IllegalArgumentException("비동기 실행을 지원하지 않는 도구입니다: " + toolName);
            }
            future = jobs.submit(() -> {
                try {
                    return runner.run(toolName, arguments);
                } finally {
                    completedAt.put(id, System.currentTimeMillis());
                }
            });
        } catch (RejectedExecutionException e) {
            throw new IllegalStateException("작업 대기열이 가득 찼습니다. 잠시 후 다시 시도하세요.");
        }
        tasks.put(id, future);
        ObjectNode result = json.createObjectNode();
        result.put("success", true);
        result.put("task_id", id);
        return result;
    }

    static ObjectNode taskStatus(JsonNode a, ObjectMapper json, Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) {
        Future<JsonNode> future = task(a, tasks, completedAt, ttlMs);
        ObjectNode result = json.createObjectNode();
        result.put("task_id", requiredText(a, "task_id"));
        result.put("status", future.isCancelled() ? "cancelled" : future.isDone() ? "completed" : "running");
        return result;
    }

    static ObjectNode taskResult(JsonNode a, ObjectMapper json, Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) throws Exception {
        Future<JsonNode> future = task(a, tasks, completedAt, ttlMs);
        if (!future.isDone()) throw new IllegalStateException("작업이 아직 완료되지 않았습니다.");
        if (future.isCancelled()) throw new IllegalStateException("작업이 취소되었습니다.");
        ObjectNode result = json.createObjectNode();
        result.set("result", future.get());
        return result;
    }

    static ObjectNode acknowledge(JsonNode a, ObjectMapper json, Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) {
        String id = requiredText(a, "task_id");
        Future<JsonNode> future = task(a, tasks, completedAt, ttlMs);
        if (!future.isDone()) throw new IllegalStateException("실행 중인 작업은 확인 처리할 수 없습니다.");
        tasks.remove(id, future);
        completedAt.remove(id);
        ObjectNode result = json.createObjectNode();
        result.put("acknowledged", true);
        result.put("task_id", id);
        return result;
    }

    static void cleanupExpiredTasks(Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Future<JsonNode>> entry : tasks.entrySet()) {
            String id = entry.getKey();
            Future<JsonNode> future = entry.getValue();
            if (future.isDone()) {
                long finishedAt = completedAt.computeIfAbsent(id, ignored -> now);
                if (now - finishedAt >= ttlMs) {
                    tasks.remove(id, future);
                    completedAt.remove(id);
                }
            }
        }
    }

    static ObjectNode cancel(JsonNode a, ObjectMapper json, Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) {
        Future<JsonNode> future = task(a, tasks, completedAt, ttlMs);
        boolean cancelled = future.cancel(true);
        ObjectNode result = json.createObjectNode();
        result.put("cancelled", cancelled);
        if (cancelled) {
            result.put("status", "cancellation_requested");
        } else if (future.isCancelled()) {
            result.put("status", "already_cancelled");
        } else if (future.isDone()) {
            result.put("status", "already_completed");
        } else {
            result.put("status", "not_cancelled");
        }
        return result;
    }

    static Future<JsonNode> task(JsonNode a, Map<String, Future<JsonNode>> tasks,
            Map<String, Long> completedAt, long ttlMs) {
        cleanupExpiredTasks(tasks, completedAt, ttlMs);
        String id = requiredText(a, "task_id");
        Future<JsonNode> future = tasks.get(id);
        if (future == null) throw new IllegalArgumentException("작업을 찾을 수 없습니다.");
        return future;
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank()) {
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        }
        return value.asText();
    }
}
