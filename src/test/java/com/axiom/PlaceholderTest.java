package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class PlaceholderTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void handlesInitializeListAndCalculateRequests() throws Exception {
        String requests = """
            {"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
            {"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}
            {"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"calculate","arguments":{"operation":"multiply","a":6,"b":7}}}
            """;

        var originalIn = System.in;
        var originalOut = System.out;
        var output = new ByteArrayOutputStream();
        try {
            System.setIn(new java.io.ByteArrayInputStream(requests.getBytes(StandardCharsets.UTF_8)));
            System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8));
            Main.main(new String[0]);
        } finally {
            System.setIn(originalIn);
            System.setOut(originalOut);
        }

        String[] lines = output.toString(StandardCharsets.UTF_8).strip().split("\\R");
        assertEquals(3, lines.length);

        JsonNode initialize = JSON.readTree(lines[0]);
        assertEquals("2.0", initialize.path("jsonrpc").asText());
        assertEquals("axiom-engine", initialize.path("result").path("serverInfo").path("name").asText());

        JsonNode list = JSON.readTree(lines[1]);
        assertTrue(list.path("result").path("tools").size() >= 8);

        JsonNode call = JSON.readTree(lines[2]);
        assertFalse(call.has("error"));
        String text = call.path("result").path("content").get(0).path("text").asText();
        assertEquals(42.0, JSON.readTree(text).path("result").asDouble());
    }
}
