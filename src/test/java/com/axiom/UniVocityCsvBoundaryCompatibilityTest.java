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

class UniVocityCsvBoundaryCompatibilityTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void groupAndPipelineAcceptCarriageReturnOnlyRecordSeparators() throws Exception {
        String csv = "department,score\rA,10\rA,20\rB,30\r";
        assertBothPaths(csv, Map.of("A", new double[]{2, 15}, "B", new double[]{1, 30}));
    }

    @Test
    void groupAndPipelineStripUtf8BomFromFirstHeader() throws Exception {
        String csv = "\uFEFFdepartment,score\r\nA,10\r\nB,20\r\n";
        assertBothPaths(csv, Map.of("A", new double[]{1, 10}, "B", new double[]{1, 20}));
    }

    @Test
    void groupAndPipelineProcessMoreThanOnePageOfRows() throws Exception {
        StringBuilder csv = new StringBuilder("department,score\r\n");
        for (int i = 1; i <= 300; i++) {
            String department = switch ((i - 1) % 3) {
                case 0 -> "A";
                case 1 -> "B";
                default -> "C";
            };
            csv.append(department).append(',').append(i).append("\r\n");
        }
        assertBothPaths(csv.toString(), Map.of(
            "A", new double[]{100, 149.5},
            "B", new double[]{100, 150.5},
            "C", new double[]{100, 151.5}
        ));
    }

    private static void assertBothPaths(String csv, Map<String, double[]> expected) throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String name = "univocity-boundary-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(name);
        Files.writeString(input, csv, StandardCharsets.UTF_8);
        try {
            Path grouped = invokeGroup(name);
            try {
                assertOutput(grouped, expected);
            } finally {
                Files.deleteIfExists(grouped);
            }

            Path pipelined = invokePipeline(name);
            try {
                assertOutput(pipelined, expected);
            } finally {
                Files.deleteIfExists(pipelined);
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

        Method method = Main.class.getDeclaredMethod("groupDataset", JsonNode.class);
        method.setAccessible(true);
        JsonNode result = (JsonNode) method.invoke(null, args);
        assertTrue(result.path("success").asBoolean(), result.toString());
        return Path.of(result.path("output_file").asText());
    }

    private static Path invokePipeline(String name) throws Exception {
        ObjectNode args = JSON.createObjectNode().put("file", name);
        ObjectNode group = args.putObject("group").put("group_column", "department");
        var aggregations = group.putArray("aggregations");
        aggregations.addObject().put("operation", "count");
        aggregations.addObject().put("operation", "mean").put("numeric_column", "score");

        Method method = Main.class.getDeclaredMethod("pipelineDataset", JsonNode.class);
        method.setAccessible(true);
        JsonNode result = (JsonNode) method.invoke(null, args);
        assertTrue(result.path("success").asBoolean(), result.toString());
        assertEquals("streaming_group_single_read_single_write", result.path("pipeline_mode").asText());
        return Path.of(result.path("output_file").asText());
    }

    private static void assertOutput(Path output, Map<String, double[]> expected) throws Exception {
        Map<String, double[]> actual = new LinkedHashMap<>();
        try (Reader reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder()
                 .setHeader()
                 .setSkipHeaderRecord(true)
                 .get()
                 .parse(reader)) {
            for (CSVRecord record : parser) {
                actual.put(record.get(0), new double[]{
                    Double.parseDouble(record.get(1)),
                    Double.parseDouble(record.get(2))
                });
            }
        }

        assertEquals(expected.keySet(), actual.keySet());
        for (Map.Entry<String, double[]> entry : expected.entrySet()) {
            assertArrayEquals(entry.getValue(), actual.get(entry.getKey()), 0.0000001, entry.getKey());
        }
    }
}
