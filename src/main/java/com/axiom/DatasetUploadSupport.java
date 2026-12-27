package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;

final class DatasetUploadSupport {
    @FunctionalInterface
    interface HeaderValidator {
        void validate(List<String> headers);
    }

    private DatasetUploadSupport() {}

    static ObjectNode upload(JsonNode a, Path inputDirectory, long maxCsvBytes,
                             ObjectMapper json, HeaderValidator headerValidator) throws IOException {
        String name = requiredText(a, "file");
        if (!name.toLowerCase(Locale.ROOT).endsWith(".csv")) {
            throw new IllegalArgumentException("업로드 파일명은 .csv 확장자를 사용해야 합니다.");
        }
        if (name.contains("/") || name.contains("\\") || name.equals(".") || name.equals("..")) {
            throw new IllegalArgumentException("파일명만 지정할 수 있습니다.");
        }
        String content = requiredText(a, "content");
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > maxCsvBytes) {
            throw new IllegalArgumentException("CSV 내용은 비어 있지 않아야 하며 25 MiB 이하여야 합니다.");
        }
        Files.createDirectories(inputDirectory);
        Path target = inputDirectory.resolve(name).normalize();
        if (!target.startsWith(inputDirectory) || Files.isSymbolicLink(target)) {
            throw new IllegalArgumentException("잘못된 파일명 또는 심볼릭 링크입니다.");
        }
        try {
            Files.write(target, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (FileAlreadyExistsException e) {
            throw new IllegalArgumentException("같은 이름의 파일이 이미 있습니다. 다른 파일명을 사용하세요.");
        }
        try {
            long rows;
            List<String> headers;
            CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
            try (Reader reader = Files.newBufferedReader(target, StandardCharsets.UTF_8);
                 CSVParser parser = format.parse(reader)) {
                headers = parser.getHeaderNames();
                headerValidator.validate(headers);
                rows = 0;
                for (CSVRecord record : parser) {
                    if (record.size() != headers.size()) {
                        throw new IllegalArgumentException("CSV 각 행의 열 수가 헤더와 일치하지 않습니다.");
                    }
                    rows++;
                }
            }
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("file", name);
            result.put("bytes", bytes.length);
            result.put("rows", rows);
            result.set("columns", json.valueToTree(headers));
            return result;
        } catch (Exception e) {
            Files.deleteIfExists(target);
            throw e;
        }
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank()) {
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        }
        return value.asText();
    }
}
