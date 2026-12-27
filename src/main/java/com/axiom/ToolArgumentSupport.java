package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;

/** Shared validation for required MCP tool arguments. */
final class ToolArgumentSupport {
    private ToolArgumentSupport() {}

    static int requiredInt(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("필수 정수 누락 또는 범위 초과: " + key);
        }
        return value.asInt();
    }

    static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank()) {
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        }
        return value.asText();
    }

    static double requiredDouble(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException("필수 숫자 누락: " + key);
        }
        double number = value.asDouble();
        if (!Double.isFinite(number)) {
            throw new IllegalArgumentException("유효하지 않은 숫자: " + key);
        }
        return number;
    }
}
