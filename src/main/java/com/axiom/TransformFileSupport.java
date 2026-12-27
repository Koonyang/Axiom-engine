package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Implements CSV column selection, removal, and renaming. */
final class TransformFileSupport {
    private TransformFileSupport() {}

    static ObjectNode transform(JsonNode a, Path input, Path output, Path root,
                                ObjectMapper json, Runnable checkCancellation,
                                Consumer<List<String>> validateHeaders) throws IOException {
        Path[] tempOutput = new Path[1];
        List<String> selected = new ArrayList<>();
        List<String> dropped = new ArrayList<>();
        Map<String, String> renamed = new LinkedHashMap<>();
        if (a.has("select_columns")) {
            JsonNode values = a.path("select_columns");
            if (!values.isArray() || values.isEmpty())
                throw new IllegalArgumentException("select_columns는 비어 있지 않은 배열이어야 합니다.");
            for (JsonNode value : values) {
                if (!value.isTextual() || value.asText().isBlank())
                    throw new IllegalArgumentException("select_columns에는 열 이름 문자열만 지정할 수 있습니다.");
                if (selected.contains(value.asText()))
                    throw new IllegalArgumentException("선택 열 이름이 중복되었습니다: " + value.asText());
                selected.add(value.asText());
            }
        }
        if (a.has("drop_columns")) {
            JsonNode values = a.path("drop_columns");
            if (!values.isArray() || values.isEmpty())
                throw new IllegalArgumentException("drop_columns는 비어 있지 않은 배열이어야 합니다.");
            for (JsonNode value : values) {
                if (!value.isTextual() || value.asText().isBlank())
                    throw new IllegalArgumentException("drop_columns에는 열 이름 문자열만 지정할 수 있습니다.");
                if (dropped.contains(value.asText()))
                    throw new IllegalArgumentException("제거 열 이름이 중복되었습니다: " + value.asText());
                dropped.add(value.asText());
            }
        }
        if (!selected.isEmpty() && !dropped.isEmpty())
            throw new IllegalArgumentException("select_columns와 drop_columns는 함께 사용할 수 없습니다.");
        if (a.has("rename_columns")) {
            JsonNode mappings = a.path("rename_columns");
            if (!mappings.isObject() || mappings.isEmpty())
                throw new IllegalArgumentException("rename_columns는 비어 있지 않은 객체여야 합니다.");
            mappings.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isTextual() || entry.getValue().asText().isBlank())
                    throw new IllegalArgumentException("변경할 열 이름은 비어 있지 않은 문자열이어야 합니다.");
                renamed.put(entry.getKey(), entry.getValue().asText());
            });
        }
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            List<String> sourceHeaders = parser.getHeaderNames();
            validateHeaders.accept(sourceHeaders);
            for (String column : selected)
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("선택한 열을 찾을 수 없습니다: " + column);
            for (String column : dropped)
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("제거할 열을 찾을 수 없습니다: " + column);
            for (String column : renamed.keySet())
                if (!sourceHeaders.contains(column)) throw new IllegalArgumentException("이름을 변경할 열을 찾을 수 없습니다: " + column);
            List<String> outputHeaders = new ArrayList<>();
            for (String header : sourceHeaders) {
                if (!selected.isEmpty() && !selected.contains(header)) continue;
                if (dropped.contains(header)) continue;
                outputHeaders.add(renamed.getOrDefault(header, header));
            }
            if (outputHeaders.isEmpty()) throw new IllegalArgumentException("변환 후 열이 하나도 남지 않습니다.");
            if (new HashSet<>(outputHeaders).size() != outputHeaders.size())
                throw new IllegalArgumentException("변환 후 열 이름이 중복됩니다.");
            long rows = 0;
            tempOutput[0] = Files.createTempFile(output.getParent(), ".transform-", ".tmp");
            try (Writer writer = Files.newBufferedWriter(tempOutput[0], StandardCharsets.UTF_8);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT.builder()
                     .setHeader(outputHeaders.toArray(String[]::new)).get())) {
                for (CSVRecord record : parser) {
                    checkCancellation.run();
                    List<String> values = new ArrayList<>();
                    for (String header : sourceHeaders) {
                        if (!selected.isEmpty() && !selected.contains(header)) continue;
                        if (dropped.contains(header)) continue;
                        values.add(record.get(header));
                    }
                    printer.printRecord(values);
                    rows++;
                }
            }
            try {
                Files.move(tempOutput[0], output, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tempOutput[0], output, StandardCopyOption.REPLACE_EXISTING);
            }
            tempOutput[0] = null;
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("output_file", root.relativize(output).toString());
            result.put("bytes", Files.size(output));
            result.put("output_rows", rows);
            result.set("output_columns", json.valueToTree(outputHeaders));
            return result;
        } catch (IOException | RuntimeException e) {
            if (tempOutput[0] != null) Files.deleteIfExists(tempOutput[0]);
            throw e;
        }
    }
}
