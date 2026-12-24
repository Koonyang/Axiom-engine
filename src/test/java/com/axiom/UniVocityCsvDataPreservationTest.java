package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;

import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class UniVocityCsvDataPreservationTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void groupAndPipelinePreserveCommentLikeWhitespaceBlankNumericAndLongCells() throws Exception {
        String longKey = "L".repeat(5000);
        String csv = "department,score\r\n"
            + "#1팀,10\r\n"
            + "A,\r\n"
            + " B,20\r\n"
            + "B,30\r\n"
            + longKey + ",40\r\n";

        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "univocity-data-preservation-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, csv, StandardCharsets.UTF_8);
        try {
            Path grouped = invokeGroup(name);
            try {
                assertOutput(grouped, longKey);
            } finally {
                Files.deleteIfExists(grouped);
            }

            Path pipelined = invokePipeline(name);
            try {
                assertOutput(pipelined, longKey);
            } finally {
                Files.deleteIfExists(pipelined);
            }
        } finally {
            Files.deleteIfExists(input);
        }
    }


    // Empty numeric cells must not abort a grouped pipeline filter.
    @Test
    void groupedPipelineFilterTreatsEmptyCellsAsEmptyStrings() throws Exception {
        String csv = "department,score\r\nA,\r\n B,20\r\nB,30\r\nL,40\r\n";
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "univocity-empty-filter-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, csv, StandardCharsets.UTF_8);
        try {
            ObjectNode args = JSON.createObjectNode().put("file", name);
            ObjectNode group = args.putObject("group").put("group_column", "department");
            var aggregations = group.putArray("aggregations");
            aggregations.addObject().put("operation", "count");
            aggregations.addObject().put("operation", "mean").put("numeric_column", "score");
            var filters = args.putArray("filters");
            filters.addObject().put("column", "score").put("operator", "gte").put("value", "15");
            var method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
            method.setAccessible(true);
            JsonNode result = (JsonNode) method.invoke(null, args);
            assertTrue(result.path("success").asBoolean(), result.toString());
            assertEquals(4, result.path("input_rows").asInt());
            assertEquals("streaming_group_single_read_single_write", result.path("pipeline_mode").asText());
            Path output = Path.of(result.path("output_file").asText());
            try {
                Map<String, String> counts = new LinkedHashMap<>();
                try (Reader reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                     CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                    for (CSVRecord record : parser) counts.put(record.get(0), record.get(1));
                }
                assertEquals(Map.of(" B", "1", "B", "1", "L", "1"), counts);
            } finally {
                Files.deleteIfExists(output);
            }
        } finally {
            Files.deleteIfExists(input);
        }
    }

    private static Path invokeGroup(String name) throws Exception {
        ObjectNode args = JSON.createObjectNode()
            .put("file", name)
            .put("group_column", "department");
        var aggregations = args.putArray("aggregations");
        aggregations.addObject().put("operation", "count");
        aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

        var method = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
        method.setAccessible(true);
        JsonNode result = (JsonNode) method.invoke(null, args);
        assertTrue(result.path("success").asBoolean(), result.toString());
        assertEquals(5, result.path("rows_processed").asInt());
        return Path.of(result.path("output_file").asText());
    }

    private static Path invokePipeline(String name) throws Exception {
        ObjectNode args = JSON.createObjectNode().put("file", name);
        ObjectNode group = args.putObject("group").put("group_column", "department");
        var aggregations = group.putArray("aggregations");
        aggregations.addObject().put("operation", "count");
        aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

        var method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
        method.setAccessible(true);
        JsonNode result = (JsonNode) method.invoke(null, args);
        assertTrue(result.path("success").asBoolean(), result.toString());
        assertEquals(5, result.path("input_rows").asInt());
        assertEquals("streaming_group_single_read_single_write", result.path("pipeline_mode").asText());
        return Path.of(result.path("output_file").asText());
    }

    private static void assertOutput(Path output, String longKey) throws Exception {
        Map<String, String[]> actual = new LinkedHashMap<>();
        try (Reader reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder()
                 .setHeader()
                 .setSkipHeaderRecord(true)
                 .get()
                 .parse(reader)) {
            for (CSVRecord record : parser) {
                actual.put(record.get(0), new String[]{record.get(1), record.get(2)});
            }
        }

        assertEquals(5, actual.size());
        assertArrayEquals(new String[]{"1", "10.0"}, actual.get("#1팀"));
        assertArrayEquals(new String[]{"1", ""}, actual.get("A"));
        assertArrayEquals(new String[]{"1", "20.0"}, actual.get(" B"));
        assertArrayEquals(new String[]{"1", "30.0"}, actual.get("B"));
        assertArrayEquals(new String[]{"1", "40.0"}, actual.get(longKey));
        assertNotNull(actual.get(longKey));
        assertEquals(5000, actual.keySet().stream()
            .filter(key -> key.startsWith("L"))
            .findFirst().orElseThrow().length());
    }
}
