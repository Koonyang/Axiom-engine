package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class GroupDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void compactResponseUsesColumnsAndArrayRowsAndRoundsNumbers() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "group-compact-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        Files.writeString(input,
            "team,score\\nA,0.8536458333333333\\nA,0\\nB,1.23456\\n");
        Path output = null;
        try {
            Method group = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
            group.setAccessible(true);
            ObjectNode args = JSON.createObjectNode()
                .put("file", inputName)
                .put("group_column", "team")
                .put("response_format", "compact")
                .put("decimal_places", 4);
            var aggregations = args.putArray("aggregations");
            aggregations.addObject().put("operation", "count");
            aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

            JsonNode result = (JsonNode) group.invoke(null, args);
            assertTrue(result.path("success").asBoolean());
            assertFalse(result.has("groups"));
            assertFalse(result.has("output_columns"));
            assertEquals("team", result.path("columns").get(0).asText());
            assertEquals("count", result.path("columns").get(1).asText());
            assertEquals("score_mean", result.path("columns").get(2).asText());
            assertEquals(2, result.path("rows").size());
            assertEquals("A", result.path("rows").get(0).get(0).asText());
            assertEquals(2, result.path("rows").get(0).get(1).asInt());
            assertEquals(0.4268, result.path("rows").get(0).get(2).asDouble(), 0.0000001);
            assertEquals("B", result.path("rows").get(1).get(0).asText());
            assertEquals(1.2346, result.path("rows").get(1).get(2).asDouble(), 0.0000001);

            output = Path.of(result.path("output_file").asText());
            assertTrue(Files.isRegularFile(output));
            String csv = Files.readString(output);
            assertTrue(csv.contains("0.4268"));
            assertTrue(csv.contains("1.2346"));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void groupSchemaPublishesCompactAndRoundingOptions() {
        JsonNode tools = Main.toolsList().path("tools");
        JsonNode schema = null;
        for (JsonNode tool : tools) {
            if ("group_dataset".equals(tool.path("name").asText())) {
                schema = tool.path("inputSchema");
                break;
            }
        }
        assertNotNull(schema);
        assertEquals("string", schema.path("properties").path("response_format").path("type").asText());
        assertEquals("compact", schema.path("properties").path("response_format").path("enum").get(1).asText());
        assertEquals("integer", schema.path("properties").path("decimal_places").path("type").asText());
        assertEquals(0, schema.path("properties").path("decimal_places").path("minimum").asInt());
        assertEquals(12, schema.path("properties").path("decimal_places").path("maximum").asInt());
    }
}
