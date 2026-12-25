package com.axiom;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SortValueSupportTest {
    @Test
    void parsesFiniteNumbersAndRejectsInvalidValues() {
        assertEquals(-12.5, SortValueSupport.parseFiniteNumber(" -12.5 "));
        assertThrows(IllegalArgumentException.class, () -> SortValueSupport.parseFiniteNumber("NaN"));
        assertThrows(IllegalArgumentException.class, () -> SortValueSupport.parseFiniteNumber("Infinity"));
        assertThrows(IllegalArgumentException.class, () -> SortValueSupport.parseFiniteNumber("abc"));
    }

    @Test
    void comparesTextCaseInsensitivelyAndNumericValuesNumerically() {
        assertTrue(SortValueSupport.compare("alpha", "BETA", "text", "asc") < 0);
        assertTrue(SortValueSupport.compare("10", "2", "numeric", "asc") > 0);
        assertTrue(SortValueSupport.compare("10", "2", "numeric", "desc") < 0);
    }
}
