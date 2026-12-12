package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class AddColumnDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void addsCalculatedColumnAndAllowsChainingFromOutput() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        String filename = "add-column-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(filename);
        Files.writeString(input, "name,salary\nKim,4000\nLee,3000\n");

        Path output = null;
        Path chainedOutput = null;
        try {
            JsonNode result = addColumn(JSON.createObjectNode()
                .put("file", filename)
                .put("new_column", "bonus_salary")
                .put("source_column", "salary")
                .put("operation", "add")
                .put("value", 500));

            assertTrue(result.path("success").asBoolean());
            assertEquals(2, result.path("output_rows").asInt());
            assertEquals(3, result.path("output_columns").size());
            assertEquals(4500.0, result.path("preview").get(0).path("bonus_salary").asDouble());
            assertEquals(3500.0, result.path("preview").get(1).path("bonus_salary").asDouble());
            output = Path.of(result.path("output_file").asText());
            assertTrue(Files.isRegularFile(output));

            JsonNode chained = addColumn(JSON.createObjectNode()
                .put("file", result.path("output_file").asText())
                .put("new_column", "half_bonus")
                .put("source_column", "bonus_salary")
                .put("operation", "divide")
                .put("value", 2));
            chainedOutput = Path.of(chained.path("output_file").asText());
            assertEquals(2250.0, chained.path("preview").get(0).path("half_bonus").asDouble());

            Method read = Main.class.getDeclaredMethod("readDatasetChunk", JsonNode.class);
            read.setAccessible(true);
            JsonNode chunk = (JsonNode) read.invoke(null, JSON.createObjectNode()
                .put("file", chained.path("output_file").asText()).put("offset", 0).put("limit", 10));
            assertEquals(2, chunk.path("returned").asInt());
            assertEquals("2250.0", chunk.path("rows").get(0).get(3).asText());
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
            if (chainedOutput != null) Files.deleteIfExists(chainedOutput);
        }
    }

    @Test
    void rejectsDuplicateColumnsNonNumericValuesAndDivisionByZero() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        String filename = "add-column-invalid-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(filename);
        Files.writeString(input, "name,amount\nKim,not-a-number\n");
        try {
            assertThrows(IllegalArgumentException.class, () -> addColumn(JSON.createObjectNode()
                .put("file", filename).put("new_column", "amount2").put("source_column", "amount")
                .put("operation", "add").put("value", 1)));
            assertThrows(IllegalArgumentException.class, () -> addColumn(JSON.createObjectNode()
                .put("file", filename).put("new_column", "amount").put("source_column", "amount")
                .put("operation", "add").put("value", 1)));
            assertThrows(IllegalArgumentException.class, () -> addColumn(JSON.createObjectNode()
                .put("file", filename).put("new_column", "amount2").put("source_column", "amount")
                .put("operation", "divide").put("value", 0)));
        } finally {
            Files.deleteIfExists(input);
        }
    }

    @Test
    void supportsSubtractAndMultiply() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        String filename = "add-column-ops-" + UUID.randomUUID() + ".csv";
        Path input = Path.of("data/input").resolve(filename);
        Files.writeString(input, "value\n8\n");
        Path subtractOutput = null;
        Path multiplyOutput = null;
        try {
            JsonNode subtract = addColumn(JSON.createObjectNode().put("file", filename)
                .put("new_column", "minus").put("source_column", "value")
                .put("operation", "subtract").put("value", 3));
            subtractOutput = Path.of(subtract.path("output_file").asText());
            assertEquals(5.0, subtract.path("preview").get(0).path("minus").asDouble());

            JsonNode multiply = addColumn(JSON.createObjectNode().put("file", filename)
                .put("new_column", "times").put("source_column", "value")
                .put("operation", "multiply").put("value", 3));
            multiplyOutput = Path.of(multiply.path("output_file").asText());
            assertEquals(24.0, multiply.path("preview").get(0).path("times").asDouble());
        } finally {
            Files.deleteIfExists(input);
            if (subtractOutput != null) Files.deleteIfExists(subtractOutput);
            if (multiplyOutput != null) Files.deleteIfExists(multiplyOutput);
        }
    }

    private static JsonNode addColumn(ObjectNode args) throws Exception {
        Method method = Main.class.getDeclaredMethod("addColumnDataset", JsonNode.class);
        method.setAccessible(true);
        try {
            return (JsonNode) method.invoke(null, args);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception cause) throw cause;
            throw e;
        }
    }
}
