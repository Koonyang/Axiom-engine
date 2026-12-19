package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.*;

class RemoteCsvImportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void rejectsNonRawGithubHostsBeforeNetworkAccess() throws Exception {
        Method method = Main.class.getDeclaredMethod("importDatasetFromUrl",
            com.fasterxml.jackson.databind.JsonNode.class);
        method.setAccessible(true);
        ObjectNode args = JSON.createObjectNode()
            .put("file", "remote.csv")
            .put("url", "https://example.com/data.csv");
        InvocationTargetException error = assertThrows(InvocationTargetException.class,
            () -> method.invoke(null, args));
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
        assertTrue(error.getCause().getMessage().contains("raw.githubusercontent.com"));
    }

    @Test
    void rejectsHttpAndUrlsWithCredentialsOrQueryParameters() throws Exception {
        Method method = Main.class.getDeclaredMethod("importDatasetFromUrl",
            com.fasterxml.jackson.databind.JsonNode.class);
        method.setAccessible(true);
        for (String url : new String[] {
            "http://raw.githubusercontent.com/owner/repo/main/data.csv",
            "https://user@raw.githubusercontent.com/owner/repo/main/data.csv",
            "https://raw.githubusercontent.com/owner/repo/main/data.csv?token=abc"
        }) {
            ObjectNode args = JSON.createObjectNode().put("file", "remote.csv").put("url", url);
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                () -> method.invoke(null, args));
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
        }
    }
}
