package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;

import java.io.Reader;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class UniVocityCsvCompatibilityTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String CSV =
        "department,note,score\r\n" +
        "IT,\"comma, value\",10\r\n" +
        "IT,\"line one\r\nline two\",20\r\n" +
        "HR,\"say \"\"hello\"\"\",30\r\n" +
        "HR,\"한글 값\",40\r\n" +
        "\r\n";

    @Test
    void groupDatasetPreservesQuotedCommaMultilineEscapedQuoteUtf8AndSkipsBlankLines() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "univocity-compat-group-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, CSV, StandardCharsets.UTF_8);
        Path output = null;
        try {
            ObjectNode args = JSON.createObjectNode()
                .put("file", name)
                .put("group_column", "note");
            var aggregations = args.putArray("aggregations");
            aggregations.addObject().put("operation", "count");
            aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

            Method method = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
            method.setAccessible(true);
            JsonNode result = (JsonNode) method.invoke(null, args);

            assertTrue(result.path("success").asBoolean());
            assertEquals(4, result.path("rows_processed").asInt());
            assertEquals(4, result.path("group_count").asInt());
            output = Path.of(result.path("output_file").asText());
            assertGroups(output);
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void groupedPipelinePreservesQuotedCommaMultilineEscapedQuoteUtf8AndSkipsBlankLines() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "univocity-compat-pipeline-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, CSV, StandardCharsets.UTF_8);
        Path output = null;
        try {
            ObjectNode args = JSON.createObjectNode().put("file", name);
            ObjectNode group = args.putObject("group").put("group_column", "note");
            var aggregations = group.putArray("aggregations");
            aggregations.addObject().put("operation", "count");
            aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

            Method method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
            method.setAccessible(true);
            JsonNode result = (JsonNode) method.invoke(null, args);

            assertTrue(result.path("success").asBoolean());
            assertEquals(4, result.path("input_rows").asInt());
            assertEquals(4, result.path("output_rows").asInt());
            assertEquals("streaming_group_single_read_single_write", result.path("pipeline_mode").asText());
            output = Path.of(result.path("output_file").asText());
            assertGroups(output);
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    private static void assertGroups(Path output) throws Exception {
        Map<String, double[]> actual = new LinkedHashMap<>();
        try (Reader reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder()
                 .setHeader()
                 .setSkipHeaderRecord(true)
                 .get()
                 .parse(reader)) {
            for (CSVRecord record : parser) {
                actual.put(record.get(0), new double[] {
                    Double.parseDouble(record.get(1)),
                    Double.parseDouble(record.get(2))
                });
            }
        }

        assertEquals(4, actual.size());
        assertArrayEquals(new double[] {1.0, 10.0}, actual.get("comma, value"), 0.0000001);
        assertArrayEquals(new double[] {1.0, 20.0}, actual.get("line one\r\nline two"), 0.0000001);
        assertArrayEquals(new double[] {1.0, 30.0}, actual.get("say \"hello\""), 0.0000001);
        assertArrayEquals(new double[] {1.0, 40.0}, actual.get("한글 값"), 0.0000001);
    }
}
