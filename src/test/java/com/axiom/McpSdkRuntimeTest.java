package com.axiom;

import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class McpSdkRuntimeTest {
    @Test
    void registersAxiomToolsThroughOfficialSdkWithInputSchemas() throws Exception {
        McpSyncServer server = McpSdkRuntime.createStdioServer(
            new ByteArrayInputStream(new byte[0]), new ByteArrayOutputStream());
        try {
            var tools = server.listTools();
            Set<String> names = tools.stream().map(McpSchema.Tool::name).collect(Collectors.toSet());

            assertTrue(names.containsAll(Set.of(
                "calculate", "matrix_operation", "upload_dataset", "delete_dataset",
                "analyze_dataset", "benchmark_dataset", "group_dataset", "read_dataset_chunk",
                "inspect_output_storage", "preview_output_cleanup",
                "sort_dataset", "filter_dataset", "transform_file", "add_column_dataset",
                "routine_suggest", "memory_tidy", "submit_batch", "get_task_status", "get_task_result", "acknowledge_task", "cancel_task")));

            McpSchema.Tool group = tools.stream()
                .filter(tool -> tool.name().equals("group_dataset"))
                .findFirst().orElseThrow();
            assertEquals("object", group.inputSchema().get("type"));
            assertTrue(group.inputSchema().containsKey("properties"));
            assertFalse(group.inputSchema().isEmpty());

            var cleanupSchemaMethod = Main.class.getDeclaredMethod("cleanupPreviewSchema");
            cleanupSchemaMethod.setAccessible(true);
            com.fasterxml.jackson.databind.JsonNode cleanupSchema =
                (com.fasterxml.jackson.databind.JsonNode) cleanupSchemaMethod.invoke(null);
            assertEquals(30, cleanupSchema.path("properties").path("older_than_days").path("default").asInt());
            assertFalse(cleanupSchema.path("required").isArray()
                && java.util.stream.StreamSupport.stream(cleanupSchema.path("required").spliterator(), false)
                    .anyMatch(value -> value.asText().equals("older_than_days")));
        } finally {
            server.closeGracefully();
        }
    }

    @Test
    void keepsToolCallsConnectedToExistingAxiomExecutionLayer() throws Exception {
        String result = Main.callToolText("calculate", java.util.Map.of(
            "operation", "add", "a", 17, "b", 25));
        assertTrue(result.contains("42"));
    }
}
