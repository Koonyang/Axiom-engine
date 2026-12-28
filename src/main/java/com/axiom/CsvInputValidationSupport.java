package com.axiom;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** Shared validation rules for CSV input files and their headers. */
final class CsvInputValidationSupport {
    private CsvInputValidationSupport() {}

    static void requireSize(Path file, long maxBytes) throws IOException {
        if (Files.size(file) > maxBytes) {
            throw new IllegalArgumentException("CSV 파일은 25 MiB 이하만 처리할 수 있습니다.");
        }
    }

    static void validateHeaders(List<String> headers, int maxColumns) {
        if (headers.isEmpty() || headers.size() > maxColumns) {
            throw new IllegalArgumentException("CSV 열 수는 1~" + maxColumns + "개로 제한됩니다.");
        }
        for (String header : headers) {
            if (header == null || header.isBlank()) {
                throw new IllegalArgumentException("CSV 헤더 이름은 비어 있을 수 없습니다.");
            }
        }
    }
}
