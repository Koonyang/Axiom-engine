package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PipelineDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void filterGroupSortRunsInMemoryAndWritesOnlyFinalCsv() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "pipeline-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, "department,score\nIT,10\nHR,30\nIT,50\nHR,20\n");
        Path output = null;
        try {
            ObjectNode args = JSON.createObjectNode().put("file", name);
            args.putArray("filters").addObject()
                .put("column", "score").put("operator", ">=").put("value", "20");
            args.put("condition_logic", "and");
            ObjectNode group = args.putObject("group").put("group_column", "department");
            var aggregations = group.putArray("aggregations");
            aggregations.addObject().put("operation", "mean").put("numeric_column", "score");
            aggregations.addObject().put("operation", "count");
            group.put("decimal_places", 2);
            args.putObject("sort").put("column", "score_mean")
                .put("sort_type", "numeric").put("order", "desc");

            Method method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
            method.setAccessible(true);
            args.put("include_profile", true);
            JsonNode result = (JsonNode) method.invoke(null, args);
            assertTrue(result.path("success").asBoolean());
            assertEquals(4, result.path("input_rows").asInt());
            assertEquals(2, result.path("output_rows").asInt());
            assertEquals("streaming_group_single_read_single_write", result.path("pipeline_mode").asText());
            assertTrue(result.path("profile_ms").path("scan_filter_aggregate").isNumber());
            assertTrue(result.path("profile_ms").path("file_read").isNumber());
            assertTrue(result.path("profile_ms").path("csv_parse").isNumber());
            assertTrue(result.path("profile_ms").path("row_processing").isNumber());
            assertTrue(result.path("profile_ms").path("numeric_conversion").isNumber());
            assertTrue(result.path("profile_ms").path("aggregation").isNumber());
            for (String phase : List.of("file_read", "csv_parse", "row_processing", "numeric_conversion", "aggregation")) {
                assertTrue(result.path("profile_ms").path(phase).asDouble() >= 0.0);
            }

            assertTrue(result.path("profile_ms").path("result_materialization").isNumber());
            assertTrue(result.path("profile_ms").path("sort").isNumber());
            assertTrue(result.path("profile_ms").path("output_write").isNumber());
            assertEquals(3, result.path("steps").size());
            assertEquals("IT", result.path("preview").get(0).get(0).asText());
            assertEquals("50.0", result.path("preview").get(0).get(1).asText());
            assertEquals("HR", result.path("preview").get(1).get(0).asText());
            output = Path.of(result.path("output_file").asText());
            assertTrue(Files.isRegularFile(output));
            assertEquals("department,score_mean,count\nIT,50.0,1\nHR,25.0,2\n", Files.readString(output).replace("\r\n", "\n"));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void pipelineDecimalPlacesUsesHalfUpAndPersistsRoundedCsv() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "pipeline-rounding-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, "department,score\nA,1.23\nA,1.24\nB,2.34\nB,2.35\n");
        Path output = null;
        try {
            ObjectNode args = JSON.createObjectNode().put("file", name);
            ObjectNode group = args.putObject("group").put("group_column", "department");
            group.putArray("aggregations").addObject().put("operation", "mean").put("numeric_column", "score");
            group.put("decimal_places", 2);
            args.putObject("sort").put("column", "score_mean").put("sort_type", "numeric").put("order", "desc");
            Method method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
            method.setAccessible(true);
            JsonNode result = (JsonNode) method.invoke(null, args);
            assertTrue(result.path("success").asBoolean());
            output = Path.of(result.path("output_file").asText());
            assertEquals("department,score_mean\nB,2.35\nA,1.24\n", Files.readString(output).replace("\r\n", "\n"));
            assertEquals("2.35", result.path("preview").get(0).get(1).asText());
            assertEquals("1.24", result.path("preview").get(1).get(1).asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void groupDatasetDecimalPlacesUsesExactDecimalAccumulation() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "group-rounding-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, "department,score\nA,1.23\nA,1.24\nB,2.34\nB,2.35\n");
        Path output = null;
        try {
            ObjectNode args = JSON.createObjectNode().put("file", name).put("group_column", "department");
            args.putArray("aggregations").addObject().put("operation", "mean").put("numeric_column", "score");
            args.put("decimal_places", 2);
            Method method = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
            method.setAccessible(true);
            JsonNode result = (JsonNode) method.invoke(null, args);
            output = Path.of(result.path("output_file").asText());
            assertEquals("department,score_mean\nA,1.24\nB,2.35\n", Files.readString(output).replace("\r\n", "\n"));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void pipelineSchemaExposesAllStages() {
        JsonNode tools = Main.toolsList().path("tools");
        JsonNode schema = null;
        for (JsonNode tool : tools) if ("pipeline_dataset".equals(tool.path("name").asText())) schema = tool.path("inputSchema");
        assertNotNull(schema);
        assertTrue(schema.path("properties").has("filters"));
        assertTrue(schema.path("properties").has("group"));
        assertTrue(schema.path("properties").has("sort"));
    }
}
