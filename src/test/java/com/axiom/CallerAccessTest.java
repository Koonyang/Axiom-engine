package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class CallerAccessTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> EVE_TOOLS = Set.of("vault_put", "vault_list", "vault_get", "vault_delete",
        "routine_suggest", "memory_tidy", "get_task_status", "get_task_result", "acknowledge_task", "cancel_task");

    private static boolean allowed(Caller c, String tool, String batch) {
        try { c.requireAllowed(tool, batch); return true; } catch (IllegalArgumentException e) { return false; }
    }

    @Test
    void everyListedToolHasTheExpectedAccess() {
        for (JsonNode t : Main.toolsList().path("tools")) {
            String tool = t.path("name").asText();
            assertEquals(!tool.startsWith("vault_"), allowed(Caller.FULL, tool, "calculate"), tool);
            assertEquals(EVE_TOOLS.contains(tool), allowed(Caller.EVE, tool, "calculate"), tool);
        }
        assertTrue(allowed(Caller.EVE, "submit_batch", "memory_tidy"));
        assertFalse(allowed(Caller.EVE, "submit_batch", ""));
    }

    @Test
    void oldKeysStayFullAndUnknownScopesAreRefused() {
        assertEquals(Caller.FULL, Caller.fromRecord(null, null));
        assertEquals(Caller.EVE, Caller.fromRecord("eve", "eve"));
        assertNull(Caller.fromRecord("eve", null));
        assertNull(Caller.fromRecord("admin", null));
    }

    @Test
    void tasksAreHiddenFromOtherCallers() throws Exception {
        String id = JSON.readTree(Main.callToolText("submit_batch",
            Map.of("tool_name", "memory_tidy", "arguments", Map.of("items", List.of())), Caller.EVE)).path("task_id").asText();
        Map<String, Object> task = Map.of("task_id", id);
        for (String tool : List.of("get_task_status", "get_task_result", "acknowledge_task", "cancel_task"))
            assertEquals("작업을 찾을 수 없습니다.",
                assertThrows(IllegalArgumentException.class, () -> Main.callToolText(tool, task, Caller.FULL)).getMessage());
        assertTrue(Main.callToolText("get_task_status", task, Caller.EVE).contains("completed"));
        Main.callToolText("acknowledge_task", task, Caller.EVE);
    }

    @Test
    void vaultWithoutStorageIsAnError() {
        assertThrows(java.io.IOException.class, () -> Main.callToolText("vault_list", Map.of(), Caller.EVE));
    }

    private final HttpClient http = HttpClient.newHttpClient();
    private int port;

    private HttpResponse<String> post(String token, String session, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/mcp"))
            .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream").POST(HttpRequest.BodyPublishers.ofString(body));
        if (session != null) b.header("Mcp-Session-Id", session).header("MCP-Protocol-Version", "2025-06-18");
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String call(String token, String session, String tool, String args) throws Exception {
        return post(token, session, "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\""
            + tool + "\",\"arguments\":" + args + "}}").body();
    }

    @Test
    void accessFollowsTheKeyOfEachRequestNotTheSession() throws Exception {
        Server server = McpSdkRuntime.createHttpServer("owner", 0, t -> switch (t) {
            case "axm_live_eve" -> Caller.EVE;
            case "axm_live_full" -> Caller.FULL;
            default -> null;
        });
        server.start();
        try {
            port = ((ServerConnector) server.getConnectors()[0]).getLocalPort();
            String init = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\","
                + "\"capabilities\":{},\"clientInfo\":{\"name\":\"t\",\"version\":\"1\"}}}";
            assertEquals(401, post("axm_live_bad", null, init).statusCode());
            String session = post("owner", null, init).headers().firstValue("Mcp-Session-Id").orElseThrow();
            post("owner", session, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");

            String sum = "{\"operation\":\"add\",\"a\":17,\"b\":25}";
            assertTrue(call("owner", session, "calculate", sum).contains("42"));
            assertTrue(call("axm_live_full", session, "calculate", sum).contains("42"));
            assertTrue(call("axm_live_eve", session, "calculate", sum).contains("빌레 전용 키로는"));
            assertTrue(call("axm_live_eve", session, "memory_tidy", "{\"items\":[]}").contains("merges"));
            assertTrue(call("axm_live_eve", session, "vault_list", "{}").contains("저장소가 설정되지"));
            assertTrue(call("owner", session, "vault_list", "{}").contains("빌레 전용 키로만"));
        } finally {
            server.stop();
        }
    }
}
