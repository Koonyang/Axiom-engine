package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class R2StorageSyncTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void storageSyncIsOptionalWhenNoCredentialsAreConfigured() throws Exception {
        Path root = Files.createTempDirectory("axiom-r2-disabled-");
        Path input = Files.createDirectories(root.resolve("input"));
        Path output = Files.createDirectories(root.resolve("output"));
        assertDoesNotThrow(() -> R2StorageSync.restore(input, output));
        assertDoesNotThrow(() -> R2StorageSync.persistToolResult(
            "upload_dataset", JSON.createObjectNode(), input, output));
    }
}
