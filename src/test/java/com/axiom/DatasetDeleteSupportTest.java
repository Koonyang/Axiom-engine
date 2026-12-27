package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class DatasetDeleteSupportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir Path temp;

    @Test
    void deletesOnlyResolvedInputFileAndReturnsItsName() throws Exception {
        Path input = Files.createDirectories(temp.resolve("input"));
        Path target = Files.writeString(input.resolve("sample.csv"), "a\n1\n");
        var result = DatasetDeleteSupport.deleteInput(
            JSON.createObjectNode().put("file", "sample.csv"), name -> input.resolve(name), JSON);
        assertFalse(Files.exists(target));
        assertTrue(result.path("success").asBoolean());
        assertEquals("sample.csv", result.path("deleted").asText());
    }

    @Test
    void outputDeletionRequiresOutputPrefixAndUsesResolvedFile() throws Exception {
        Path output = Files.createDirectories(temp.resolve("output"));
        Path target = Files.writeString(output.resolve("result.csv"), "a\n1\n");
        var result = DatasetDeleteSupport.deleteOutput(
            JSON.createObjectNode().put("file", "data/output/result.csv"),
            name -> output.resolve(Path.of(name).getFileName()), JSON);
        assertFalse(Files.exists(target));
        assertEquals("data/output/result.csv", result.path("deleted").asText());

        var error = assertThrows(IllegalArgumentException.class, () ->
            DatasetDeleteSupport.deleteOutput(JSON.createObjectNode().put("file", "result.csv"),
                name -> output.resolve(name), JSON));
        assertTrue(error.getMessage().contains("data/output/"));
    }

    @Test
    void missingFilesKeepFilesystemFailureBehavior() {
        Path input = temp.resolve("input");
        FilesystemCheck check = new FilesystemCheck();
        assertNotNull(check);
        assertThrows(java.io.IOException.class, () ->
            DatasetDeleteSupport.deleteInput(JSON.createObjectNode().put("file", "missing.csv"),
                name -> input.resolve(name), JSON));
    }

    private static final class FilesystemCheck {}
}
