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

class CsvUploadTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void uploadsValidCsvAndMakesItAvailableToDatasetTools() throws Exception {
        String filename = "upload-test-" + UUID.randomUUID() + ".csv";
        String csv = "name,department,salary\\nKim,IT,4000\\nLee,HR,3000\\n";
        Method upload = Main.class.getDeclaredMethod("uploadDataset", JsonNode.class);
        upload.setAccessible(true);
        ObjectNode args = JSON.createObjectNode().put("file", filename).put("content", csv);
        JsonNode result = (JsonNode) upload.invoke(null, args);

        Path uploaded = Path.of("data/input").resolve(filename);
        try {
            assertTrue(result.path("success").asBoolean());
            assertEquals(2, result.path("rows").asInt());
            assertEquals(3, result.path("columns").size());
            assertTrue(Files.isRegularFile(uploaded));

            Method analyze = Main.class.getDeclaredMethod("analyze", JsonNode.class);
            analyze.setAccessible(true);
            JsonNode stats = (JsonNode) analyze.invoke(null, JSON.createObjectNode().put("file", filename));
            assertEquals(2, stats.path("rows").asInt());
        } finally {
            Files.deleteIfExists(uploaded);
        }
    }

    @Test
    void rejectsPathTraversalAndNonCsvNames() throws Exception {
        Method upload = Main.class.getDeclaredMethod("uploadDataset", JsonNode.class);
        upload.setAccessible(true);
        ObjectNode traversal = JSON.createObjectNode().put("file", "../escape.csv").put("content", "a\\n1\\n");
        var traversalError = assertThrows(java.lang.reflect.InvocationTargetException.class,
            () -> upload.invoke(null, traversal));
        assertInstanceOf(IllegalArgumentException.class, traversalError.getCause());

        ObjectNode extension = JSON.createObjectNode().put("file", "notes.txt").put("content", "a\\n1\\n");
        var extensionError = assertThrows(java.lang.reflect.InvocationTargetException.class,
            () -> upload.invoke(null, extension));
        assertInstanceOf(IllegalArgumentException.class, extensionError.getCause());
    }
}
