package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TransformDatasetTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @BeforeAll
    static void createTestDirectories() throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
    }

    @Test
    void selectsColumnsAndRenamesThemWhilePreservingCsvValues() throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "transform-", ".csv");
        Path output = null;
        try {
            Files.writeString(input, "id,name,note\n1,Alice,\"hello, world\"\n2,Bob,\"line one\nline two\"\n", StandardCharsets.UTF_8);
            ObjectNode args = args(input, "selected.csv");
            args.putArray("select_columns").add("name").add("note");
            args.putObject("rename_columns").put("name", "full_name");
            ObjectNode result = invokeTransform(args);
            output = Path.of(result.path("output_file").asText());
            assertEquals(2, result.path("output_rows").asInt());
            assertEquals(List.of("full_name", "note"), JSON.convertValue(result.path("output_columns"), JSON.getTypeFactory().constructCollectionType(List.class, String.class)));
            try (var reader = Files.newBufferedReader(output, StandardCharsets.UTF_8);
                 CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
                List<CSVRecord> rows = parser.getRecords();
                assertEquals("Alice", rows.get(0).get("full_name"));
                assertEquals("hello, world", rows.get(0).get("note"));
                assertEquals("line one\nline two", rows.get(1).get("note"));
            }
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void dropsColumnsAndRejectsUnknownOrDuplicateOutputNames() throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "transform-drop-", ".csv");
        Path output = null;
        try {
            Files.writeString(input, "id,name,score\n1,Alice,10\n", StandardCharsets.UTF_8);
            ObjectNode args = args(input, "dropped.csv");
            args.putArray("drop_columns").add("score");
            args.putObject("rename_columns").put("name", "person");
            ObjectNode result = invokeTransform(args);
            output = Path.of(result.path("output_file").asText());
            assertEquals(List.of("id", "person"), JSON.convertValue(result.path("output_columns"), JSON.getTypeFactory().constructCollectionType(List.class, String.class)));

            ObjectNode duplicate = args(input, "invalid.csv");
            duplicate.putObject("rename_columns").put("id", "name");
            InvocationTargetException error = assertThrows(InvocationTargetException.class, () -> invokeTransform(duplicate));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
            assertTrue(error.getCause().getMessage().contains("중복"));
            assertFalse(Files.exists(Path.of("data/output/invalid.csv")));
        } finally {
            Files.deleteIfExists(input);
            if (output != null) Files.deleteIfExists(output);
        }
    }

    @Test
    void preservesExistingOutputWhenTransformationFailsAndRejectsSamePath() throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "transform-safe-", ".csv");
        Path output = Path.of("data/output/safe-existing.csv");
        try {
            Files.writeString(input, "id,name\\n1,Alice\\n", StandardCharsets.UTF_8);
            Files.writeString(output, "keep,this\\nuntouched,yes\\n", StandardCharsets.UTF_8);

            ObjectNode invalid = args(input, "safe-existing.csv");
            invalid.putArray("select_columns").add("missing");
            InvocationTargetException error = assertThrows(InvocationTargetException.class, () -> invokeTransform(invalid));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
            assertEquals("keep,this\\nuntouched,yes\\n", Files.readString(output, StandardCharsets.UTF_8));

            ObjectNode samePath = args(output, "safe-existing.csv");
            samePath.put("file", "data/output/safe-existing.csv");
            InvocationTargetException samePathError = assertThrows(InvocationTargetException.class, () -> invokeTransform(samePath));
            assertInstanceOf(IllegalArgumentException.class, samePathError.getCause());
            assertEquals("keep,this\\nuntouched,yes\\n", Files.readString(output, StandardCharsets.UTF_8));
        } finally {
            Files.deleteIfExists(input);
            Files.deleteIfExists(output);
        }
    }

    @Test
    void rejectsSelectingAndDroppingAtTheSameTime() throws Exception {
        Path input = Files.createTempFile(Path.of("data/input"), "transform-conflict-", ".csv");
        try {
            Files.writeString(input, "id,value\n1,a\n", StandardCharsets.UTF_8);
            ObjectNode args = args(input, "conflict.csv");
            args.putArray("select_columns").add("id");
            args.putArray("drop_columns").add("value");
            InvocationTargetException error = assertThrows(InvocationTargetException.class, () -> invokeTransform(args));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
        } finally {
            Files.deleteIfExists(input);
            Files.deleteIfExists(Path.of("data/output/conflict.csv"));
        }
    }

    private static ObjectNode args(Path input, String output) throws Exception {
        Files.createDirectories(Path.of("data/input"));
        Files.createDirectories(Path.of("data/output"));
        return JSON.createObjectNode().put("file", input.getFileName().toString()).put("output", output);
    }

    private static ObjectNode invokeTransform(ObjectNode args) throws Exception {
        Method method = Main.class.getDeclaredMethod("transform", JsonNode.class);
        method.setAccessible(true);
        return (ObjectNode) method.invoke(null, args);
    }
}
