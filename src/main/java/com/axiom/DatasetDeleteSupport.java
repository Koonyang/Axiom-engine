package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Function;

final class DatasetDeleteSupport {
    private DatasetDeleteSupport() {}

    static ObjectNode deleteInput(JsonNode arguments, Function<String, Path> inputFile,
                                  ObjectMapper json) throws IOException {
        Path file = inputFile.apply(requiredText(arguments, "file"));
        Files.delete(file);
        return json.createObjectNode().put("success", true)
            .put("deleted", file.getFileName().toString());
    }

    static ObjectNode deleteOutput(JsonNode arguments, Function<String, Path> readableDatasetFile,
                                   ObjectMapper json) throws IOException {
        String requested = requiredText(arguments, "file");
        if (!requested.startsWith("data/output/")) {
            throw new IllegalArgumentException("출력 파일은 data/output/ 경로로 지정해야 합니다.");
        }
        Path file = readableDatasetFile.apply(requested);
        Files.delete(file);
        return json.createObjectNode().put("success", true)
            .put("deleted", "data/output/" + file.getFileName());
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank()) {
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        }
        return value.asText();
    }
}
