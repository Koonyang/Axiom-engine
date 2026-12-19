package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AnalyzeDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path tempDir;

    @Test
    void analyzesWideCsvWithoutParsingClearlyNonNumericCells() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "analyze-wide-", ".csv");
        List<Path> outputs = new ArrayList<>();
        try {
            StringBuilder header = new StringBuilder("score,hex,word");
            StringBuilder first = new StringBuilder("10,0x1.0p2,alpha");
            StringBuilder second = new StringBuilder("20,0x1.8p2,beta");
            for (int i = 0; i < 253; i++) {
                header.append(",extra_").append(i);
                first.append(",x");
                second.append(",x");
            }
            Files.writeString(input, header + "\n" + first + "\n" + second + "\n",
                StandardCharsets.UTF_8);

            ObjectNode args = JSON.createObjectNode().put("file", input.getFileName().toString());
            ObjectNode result = invokeAnalyze(args);
            Path output = Path.of(result.path("output_file").asText());
            outputs.add(output);

            assertEquals(2, result.path("rows").asInt());
            assertEquals(2, result.path("numeric_columns").size());
            assertEquals("score", result.path("numeric_columns").get(0).path("column").asText());
            assertEquals(15.0, result.path("numeric_columns").get(0).path("mean").asDouble());
            assertEquals("hex", result.path("numeric_columns").get(1).path("column").asText());
            assertEquals(5.0, result.path("numeric_columns").get(1).path("mean").asDouble());
        } finally {
            for (Path output : outputs) Files.deleteIfExists(output);
            Files.deleteIfExists(input);
        }
    }

    @Test
    void skipsNonFiniteAndNonNumericValuesWithoutChangingNumericStatistics() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        Path input = Files.createTempFile(Path.of("data/input"), "analyze-values-", ".csv");
        List<Path> outputs = new ArrayList<>();
        try {
            Files.writeString(input, "value\n1\nNaN\nInfinity\nword\n-3.5\n",
                StandardCharsets.UTF_8);
            ObjectNode result = invokeAnalyze(JSON.createObjectNode()
                .put("file", input.getFileName().toString()));
            outputs.add(Path.of(result.path("output_file").asText()));
            assertEquals(1, result.path("numeric_columns").size());
            assertEquals(2, result.path("numeric_columns").get(0).path("count").asInt());
            assertEquals(-1.25, result.path("numeric_columns").get(0).path("mean").asDouble());
        } finally {
            for (Path output : outputs) Files.deleteIfExists(output);
            Files.deleteIfExists(input);
        }
    }

    private static ObjectNode invokeAnalyze(ObjectNode args) throws Exception {
        Method method = Main.class.getDeclaredMethod("analyze", com.fasterxml.jackson.databind.JsonNode.class);
        method.setAccessible(true);
        return (ObjectNode) method.invoke(null, args);
    }
}
