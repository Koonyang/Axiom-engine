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

class FilterDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void supportsSymbolicGreaterThanOrEqualAndReadsFilteredOutput() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "filter-test-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        Files.writeString(input, "name,salary\nKim,4000\nLee,3000\nPark,5000\nJung,4500\nHan,6000\n");

        Path output = null;
        try {
            Method filter = Main.class.getDeclaredMethod("filter", JsonNode.class);
            filter.setAccessible(true);
            ObjectNode args = JSON.createObjectNode().put("file", inputName)
                .put("column", "salary").put("operator", ">=").put("value", "4000");
            JsonNode result = (JsonNode) filter.invoke(null, args);

            assertTrue(result.path("success").asBoolean());
            assertEquals(4, result.path("rows_kept").asInt());
            assertEquals(4, result.path("preview").size());
            assertEquals("Kim", result.path("preview").get(0).path("name").asText());
            assertEquals("Han", result.path("preview").get(3).path("name").asText());

            String outputName = result.path("output_file").asText();
            output = Path.of(outputName);
            assertTrue(Files.isRegularFile(output));

            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            ObjectNode readArgs = JSON.createObjectNode().put("file", outputName)
                .put("offset", 0).put("limit", 10);
            JsonNode chunk = (JsonNode) read.invoke(null, readArgs);
            assertEquals(4, chunk.path("returned").asInt());
            assertEquals("Kim", chunk.path("rows").get(0).get(0).asText());
            assertEquals("Han", chunk.path("rows").get(3).get(0).asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void supportsMultipleAndConditionsWithoutPreview() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "filter-multi-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        Files.writeString(input, "name,department,salary\nKim,IT,4000\nLee,HR,3000\nPark,IT,5000\nHan,IT,6000\n");
        Path output = null;
        try {
            Method filter = Main.class.getDeclaredMethod("filter", JsonNode.class);
            filter.setAccessible(true);
            ObjectNode args = JSON.createObjectNode().put("file", inputName).put("include_preview", false);
            var conditions = args.putArray("conditions");
            conditions.addObject().put("column", "department").put("operator", "==").put("value", "IT");
            conditions.addObject().put("column", "salary").put("operator", ">=").put("value", "5000");
            JsonNode result = (JsonNode) filter.invoke(null, args);
            assertEquals(2, result.path("rows_kept").asInt());
            assertFalse(result.path("preview_included").asBoolean());
            assertFalse(result.has("preview"));
            assertEquals(2, result.path("condition_count").asInt());
            output = Path.of(result.path("output_file").asText());
            String csv = Files.readString(output);
            assertTrue(csv.contains("Park,IT,5000"));
            assertTrue(csv.contains("Han,IT,6000"));
            assertFalse(csv.contains("Lee,HR,3000"));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void supportsOrConditionsAndCsvSummaryResponse() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "filter-or-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        Files.writeString(input, "name,department\nKim,IT\nLee,HR\nPark,Sales\n");
        Path output = null;
        try {
            Method filter = Main.class.getDeclaredMethod("filter", JsonNode.class);
            filter.setAccessible(true);
            ObjectNode args = JSON.createObjectNode().put("file", inputName)
                .put("condition_logic", "or").put("include_preview", false).put("response_format", "csv");
            var conditions = args.putArray("conditions");
            conditions.addObject().put("column", "department").put("operator", "==").put("value", "IT");
            conditions.addObject().put("column", "department").put("operator", "==").put("value", "Sales");
            JsonNode result = (JsonNode) filter.invoke(null, args);
            assertEquals(2, result.path("rows_kept").asInt());
            assertTrue(result.path("__mcp_text").asText().startsWith("success,output_file,rows_kept"));
            assertTrue(result.path("__mcp_text").asText().contains(",2,2,or"));
            output = Path.of(result.path("output_file").asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void supportsSymbolicLessThanAndNotEqual() throws Exception {
        Method compare = Main.class.getDeclaredMethod("compare", String.class, String.class, String.class);
        compare.setAccessible(true);
        assertTrue((boolean) compare.invoke(null, "3", "<", "4"));
        assertTrue((boolean) compare.invoke(null, "3", "!=", "4"));
        assertFalse((boolean) compare.invoke(null, "4", "<", "3"));
    }

    @Test
    void publishedFilterToolSchemaMatchesDocumentedArgumentNamesAndTypes() {
        JsonNode tools = Main.toolsList().path("tools");
        JsonNode filter = null;
        for (JsonNode tool : tools) {
            if ("filter_dataset".equals(tool.path("name").asText())) {
                filter = tool.path("inputSchema");
                break;
            }
        }
        assertNotNull(filter, "filter_dataset must be registered");
        JsonNode properties = filter.path("properties");
        assertEquals("string", properties.path("file").path("type").asText());
        assertFalse(properties.has("filename"));
        assertEquals("string", properties.path("value").path("type").asText());
        assertEquals("array", properties.path("conditions").path("type").asText());
        JsonNode conditionItem = properties.path("conditions").path("items");
        assertEquals("string", conditionItem.path("properties").path("value").path("type").asText());
        assertEquals("and", properties.path("condition_logic").path("enum").get(0).asText());
        assertEquals("or", properties.path("condition_logic").path("enum").get(1).asText());
        assertEquals("boolean", properties.path("include_preview").path("type").asText());
        assertEquals("integer", properties.path("preview_limit").path("type").asText());
        assertEquals("string", properties.path("response_format").path("type").asText());
        assertTrue(filter.path("required").toString().contains("file"));
    }
}
