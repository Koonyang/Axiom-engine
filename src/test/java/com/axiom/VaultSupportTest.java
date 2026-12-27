package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class VaultSupportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final class MemoryStore implements VaultSupport.Store {
        final Map<String, byte[]> data = new TreeMap<>();
        boolean failPut, failDelete;
        @Override public void put(String space, String id, byte[] c) throws IOException {
            if (failPut) throw new IOException("down");
            data.put(space + "/" + id, c);
        }
        @Override public List<VaultSupport.Item> list(String space) {
            return data.entrySet().stream().filter(e -> e.getKey().startsWith(space + "/"))
                .map(e -> new VaultSupport.Item(e.getKey().substring(space.length() + 1), e.getValue().length)).toList();
        }
        @Override public byte[] get(String space, String id) { return data.get(space + "/" + id); }
        @Override public void delete(String space, String id) throws IOException {
            if (failDelete) throw new IOException("down");
            data.remove(space + "/" + id);
        }
    }

    private final MemoryStore store = new MemoryStore();
    private Instant now = Instant.parse("2026-12-27T03:10:00.005Z");
    private final VaultSupport vault = new VaultSupport(store, new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId z) { return this; }
        @Override public Instant instant() { return now; }
    });

    private ObjectNode put(byte[] c) throws IOException {
        now = now.plusMillis(1);
        return vault.call("vault_put", JSON.createObjectNode().put("content", Base64.getEncoder().encodeToString(c)), "eve");
    }
    private JsonNode list() throws IOException { return vault.call("vault_list", JSON.createObjectNode(), "eve").path("backups"); }
    private ObjectNode byId(String tool, String id, String space) throws IOException {
        return vault.call(tool, JSON.createObjectNode().put("id", id), space);
    }

    @Test
    void roundTripsBinaryAndReportsTimeAndHash() throws Exception {
        byte[] content = {0, -1, 10, 34};
        ObjectNode saved = put(content);
        assertEquals("2026-12-27T03:10:00.006Z", saved.path("created_at").asText());
        ObjectNode got = byId("vault_get", saved.path("id").asText(), "eve");
        assertArrayEquals(content, Base64.getDecoder().decode(got.path("content").asText()));
        assertEquals(saved.path("sha256"), got.path("sha256"));
        assertEquals(4, list().get(0).path("bytes").asInt());
    }

    @Test
    void keepsNewestSevenAndNeverDropsAnythingWhenPutFails() throws Exception {
        String first = put(new byte[]{1}).path("id").asText();
        for (int i = 0; i < 6; i++) put(new byte[]{1});
        store.failPut = true;
        assertThrows(IOException.class, () -> put(new byte[]{9}));
        assertEquals(7, list().size());
        assertEquals(first, list().get(6).path("id").asText());
        store.failPut = false;
        String last = put(new byte[]{2}).path("id").asText();
        assertEquals(7, list().size());
        assertEquals(last, list().get(0).path("id").asText());
        assertThrows(IllegalArgumentException.class, () -> byId("vault_get", first, "eve"));
    }

    @Test
    void newBackupSurvivesClockGoingBackAndFailedCleanup() throws Exception {
        for (int i = 0; i < 7; i++) put(new byte[]{1});
        now = now.minusSeconds(3600);
        String id = put(new byte[]{5}).path("id").asText();
        assertEquals("5", String.valueOf(store.get("eve", id)[0]));
        assertEquals(7, list().size());
        store.failDelete = true;
        assertDoesNotThrow(() -> put(new byte[]{6}));
        assertEquals(8, list().size());
    }

    @Test
    void rejectsBadIdsSizesAndContent() {
        for (String id : List.of("", "../eve/x", "a", "20261227T031000005Z-zz"))
            assertThrows(IllegalArgumentException.class, () -> byId("vault_get", id, "eve"));
        assertThrows(IllegalArgumentException.class, () -> put(new byte[VaultSupport.MAX_BYTES + 1]));
        assertDoesNotThrow(() -> put(new byte[VaultSupport.MAX_BYTES]));
        for (String c : List.of("", "한글", "a*b="))
            assertThrows(IllegalArgumentException.class,
                () -> vault.call("vault_put", JSON.createObjectNode().put("content", c), "eve"));
    }

    @Test
    void deletesOneOrAllWithinTheSpace() throws Exception {
        String id = put(new byte[]{1}).path("id").asText();
        put(new byte[]{2});
        store.data.put("other/" + id, new byte[]{3});
        assertThrows(IllegalArgumentException.class, () -> vault.call("vault_delete", JSON.createObjectNode(), "eve"));
        assertThrows(IllegalArgumentException.class,
            () -> vault.call("vault_delete", JSON.createObjectNode().put("all", true).put("id", id), "eve"));
        assertEquals(1, byId("vault_delete", id, "eve").path("deleted").asInt());
        assertEquals(0, byId("vault_delete", id, "eve").path("deleted").asInt());
        assertEquals(1, vault.call("vault_delete", JSON.createObjectNode().put("all", true), "eve").path("deleted").asInt());
        assertEquals(Set.of("other/" + id), store.data.keySet());
    }
}
