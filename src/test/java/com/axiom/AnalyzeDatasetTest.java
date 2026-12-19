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

class AnalyzeDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void fastNumericCandidateCheckAcceptsJavaDecimalFormsAndRejectsText() throws Exception {
        Method check = Main.class.getDeclaredMethod("mayBeDouble", String.class);
        check.setAccessible(true);

        for (String value : new String[]{"0", "-12", "+12.5", ".5", "5.", "1.25e-3",
                "6D", "7f", "NaN", "Infinity", "-Infinity", "0x1.0p2"}) {
            assertTrue((boolean) check.invoke(null, value), value);
        }
        for (String value : new String[]{"", "x", "department", "123abc", "--1", ".", "1e"}) {
            assertFalse((boolean) check.invoke(null, value), value);
        }
    }

    @Test
    void analyzesWideCsvWithoutChangingNumericColumnStatistics() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "analyze-wide-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        StringBuilder csv = new StringBuilder("id,score,label");
        for (int i = 0; i < 253; i++) csv.append(",extra_").append(i);
        csv.append('\n');
        for (int row = 1; row <= 200; row++) {
            csv.append(row).append(',').append(row * 2).append(",text");
            for (int i = 0; i < 253; i++) csv.append(",x");
            csv.append('\n');
        }
        Files.writeString(input, csv.toString());

        Path output = null;
        try {
            Method analyze = Main.class.getDeclaredMethod("analyze", JsonNode.class);
            analyze.setAccessible(true);
            ObjectNode args = JSON.createObjectNode().put("file", inputName);
            JsonNode result = (JsonNode) analyze.invoke(null, args);

            assertTrue(result.path("success").asBoolean());
            assertEquals(200, result.path("rows").asInt());
            JsonNode stats = result.path("numeric_columns");
            assertEquals(2, stats.size());
            assertEquals("id", stats.get(0).path("column").asText());
            assertEquals(200, stats.get(0).path("count").asInt());
            assertEquals(100.5, stats.get(0).path("mean").asDouble(), 0.000001);
            assertEquals("score", stats.get(1).path("column").asText());
            assertEquals(200, stats.get(1).path("count").asInt());
            assertEquals(201.0, stats.get(1).path("mean").asDouble(), 0.000001);

            output = Path.of(result.path("output_file").asText());
            assertTrue(Files.isRegularFile(output));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void ignoresMalformedNumericLookingCellsLikeThePreviousAnalyzer() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String inputName = "analyze-mixed-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(inputName);
        Files.writeString(input, "value\n1\n2.5\n123abc\n1e\nNaN\nInfinity\n0x1.0p2\n");
        Path output = null;
        try {
            Method analyze = Main.class.getDeclaredMethod("analyze", JsonNode.class);
            analyze.setAccessible(true);
            JsonNode result = (JsonNode) analyze.invoke(null,
                JSON.createObjectNode().put("file", inputName));
            JsonNode stat = result.path("numeric_columns").get(0);
            assertEquals(3, stat.path("count").asInt());
            assertEquals(2.5, stat.path("mean").asDouble(), 0.000001);
            assertEquals(1.0, stat.path("min").asDouble(), 0.000001);
            assertEquals(4.0, stat.path("max").asDouble(), 0.000001);
            output = Path.of(result.path("output_file").asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }
}
