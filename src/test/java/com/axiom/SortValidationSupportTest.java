package com.axiom;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SortValidationSupportTest {
    @TempDir Path tempDir;

    @Test
    void validatesAscendingAndDescendingCsvOrder() throws IOException {
        Path file = write("score,name\n1,a\n2,b\n10,c\n");
        assertTrue(SortValidationSupport.isSortedCsv(file, "score", "numeric", "asc", () -> {}));
        assertFalse(SortValidationSupport.isSortedCsv(file, "score", "numeric", "desc", () -> {}));
        Path descending = write("score,name\n10,c\n2,b\n1,a\n");
        assertTrue(SortValidationSupport.isSortedCsv(descending, "score", "numeric", "desc", () -> {}));
    }

    @Test
    void returnsFalseForMissingColumnsAndInvalidNumericValues() throws IOException {
        Path file = write("score,name\n1,a\nnot-a-number,b\n");
        assertFalse(SortValidationSupport.isSortedCsv(file, "missing", "numeric", "asc", () -> {}));
        assertFalse(SortValidationSupport.isSortedCsv(file, "score", "numeric", "asc", () -> {}));
    }

    @Test
    void verifiesStableOrderForEqualNumericKeys() throws IOException {
        Path stable = write("score,id\n10,1\n10,2\n2,3\n");
        assertTrue(SortValidationSupport.isStableNumericCsv(stable, "score", "id", "desc", () -> {}));
        Path unstable = write("score,id\n10,2\n10,1\n2,3\n");
        assertFalse(SortValidationSupport.isStableNumericCsv(unstable, "score", "id", "desc", () -> {}));
    }

    @Test
    void cancellationCheckRunsDuringScanning() throws IOException {
        Path file = write("score\n1\n2\n3\n");
        AtomicInteger checks = new AtomicInteger();
        assertTrue(SortValidationSupport.isSortedCsv(file, "score", "numeric", "asc", checks::incrementAndGet));
        assertEquals(3, checks.get());
        assertThrows(IllegalStateException.class, () ->
            SortValidationSupport.isSortedCsv(file, "score", "numeric", "asc",
                () -> { throw new IllegalStateException("cancelled"); }));
    }

    private Path write(String content) throws IOException {
        Path file = tempDir.resolve("input-" + System.nanoTime() + ".csv");
        Files.writeString(file, content);
        return file;
    }
}
