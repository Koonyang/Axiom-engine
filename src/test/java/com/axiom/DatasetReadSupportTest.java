package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DatasetReadSupportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir Path temp;

    @Test
    void readsRequestedPageAndReportsPaginationMetadata() throws Exception {
        Path file = Files.writeString(temp.resolve("page.csv"),
            "name,score\nKim,10\nLee,20\nPark,30\nChoi,40\n");
        var result = DatasetReadSupport.readChunk(file,
            JSON.createObjectNode().put("offset", 1).put("limit", 2), JSON, () -> {},
            headers -> assertEquals(List.of("name", "score"), headers));

        assertTrue(result.path("success").asBoolean());
        assertEquals(4, result.path("total_rows").asInt());
        assertEquals(1, result.path("offset").asInt());
        assertEquals(2, result.path("returned").asInt());
        assertEquals(3, result.path("next_offset").asInt());
        assertTrue(result.path("has_more").asBoolean());
        assertEquals("Lee", result.path("rows").get(0).get(0).asText());
        assertEquals("30", result.path("rows").get(1).get(1).asText());
    }

    @Test
    void acceptsEndOffsetAndReturnsEmptyPage() throws Exception {
        Path file = Files.writeString(temp.resolve("end.csv"), "id\n1\n2\n");
        var result = DatasetReadSupport.readChunk(file,
            JSON.createObjectNode().put("offset", 2).put("limit", 10), JSON, () -> {}, headers -> {});
        assertEquals(0, result.path("returned").asInt());
        assertFalse(result.path("has_more").asBoolean());
        assertEquals(2, result.path("next_offset").asInt());
    }

    @Test
    void rejectsInvalidOffsetAndLimit() throws Exception {
        Path file = Files.writeString(temp.resolve("invalid.csv"), "id\n1\n");
        assertThrows(IllegalArgumentException.class, () -> DatasetReadSupport.readChunk(file,
            JSON.createObjectNode().put("offset", -1).put("limit", 1), JSON, () -> {}, headers -> {}));
        assertThrows(IllegalArgumentException.class, () -> DatasetReadSupport.readChunk(file,
            JSON.createObjectNode().put("offset", 0).put("limit", 501), JSON, () -> {}, headers -> {}));
    }
}
