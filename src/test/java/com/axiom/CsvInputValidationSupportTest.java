package com.axiom;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CsvInputValidationSupportTest {
    @TempDir Path tempDir;

    @Test
    void acceptsFilesAtOrBelowSizeLimit() throws IOException {
        Path file = tempDir.resolve("input.csv");
        Files.writeString(file, "12345");
        assertDoesNotThrow(() -> CsvInputValidationSupport.requireSize(file, 5));
        assertDoesNotThrow(() -> CsvInputValidationSupport.requireSize(file, 6));
    }

    @Test
    void rejectsFilesAboveSizeLimit() throws IOException {
        Path file = tempDir.resolve("input.csv");
        Files.writeString(file, "123456");
        assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.requireSize(file, 5));
    }

    @Test
    void validatesHeaderCountAndNames() {
        assertDoesNotThrow(() -> CsvInputValidationSupport.validateHeaders(List.of("id", "name"), 2));
        assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.validateHeaders(List.of("id", "name", "score"), 2));
        assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.validateHeaders(List.of(), 2));
        assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.validateHeaders(java.util.Arrays.asList("id", null), 2));
        assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.validateHeaders(List.of("id", "  "), 2));
    }

    @Test
    void reportsConfiguredColumnLimit() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
            () -> CsvInputValidationSupport.validateHeaders(List.of("a", "b"), 1));
        assertTrue(error.getMessage().contains("1개"));
    }
}
