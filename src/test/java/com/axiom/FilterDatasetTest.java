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
    void supportsSymbolicLessThanAndNotEqual() throws Exception {
        Method compare = Main.class.getDeclaredMethod("compare", String.class, String.class, String.class);
        compare.setAccessible(true);
        assertTrue((boolean) compare.invoke(null, "3", "<", "4"));
        assertTrue((boolean) compare.invoke(null, "3", "!=", "4"));
        assertFalse((boolean) compare.invoke(null, "4", "<", "3"));
    }
}
