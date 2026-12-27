package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ToolArgumentSupportTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void readsRequiredIntegerTextAndFiniteNumber() {
        var args = JSON.createObjectNode()
            .put("count", 12)
            .put("name", "dataset")
            .put("ratio", 1.25);
        assertEquals(12, ToolArgumentSupport.requiredInt(args, "count"));
        assertEquals("dataset", ToolArgumentSupport.requiredText(args, "name"));
        assertEquals(1.25, ToolArgumentSupport.requiredDouble(args, "ratio"));
    }

    @Test
    void preservesRequiredArgumentValidationErrors() {
        var args = JSON.createObjectNode().put("fraction", 1.5).put("blank", "  ");
        assertEquals("필수 정수 누락 또는 범위 초과: missing",
            assertThrows(IllegalArgumentException.class,
                () -> ToolArgumentSupport.requiredInt(args, "missing")).getMessage());
        assertEquals("필수 정수 누락 또는 범위 초과: fraction",
            assertThrows(IllegalArgumentException.class,
                () -> ToolArgumentSupport.requiredInt(args, "fraction")).getMessage());
        assertEquals("필수 문자열 누락: blank",
            assertThrows(IllegalArgumentException.class,
                () -> ToolArgumentSupport.requiredText(args, "blank")).getMessage());
        assertEquals("필수 숫자 누락: missing",
            assertThrows(IllegalArgumentException.class,
                () -> ToolArgumentSupport.requiredDouble(args, "missing")).getMessage());
    }

    @Test
    void rejectsNonFiniteNumbers() {
        var args = JSON.createObjectNode().put("infinity", Double.POSITIVE_INFINITY);
        assertEquals("유효하지 않은 숫자: infinity",
            assertThrows(IllegalArgumentException.class,
                () -> ToolArgumentSupport.requiredDouble(args, "infinity")).getMessage());
    }
}
