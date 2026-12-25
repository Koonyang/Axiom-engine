package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;

/** Implements the add-column dataset transformation. */
final class AddColumnSupport {
    private AddColumnSupport() {}

    static ObjectNode addColumn(JsonNode a, Path input, Path output, Path root,
                                ObjectMapper json, int maxColumns,
                                Runnable checkCancellation,
                                Consumer<List<String>> validateHeaders) throws IOException {
        String newColumn = requiredText(a, "new_column");
        String sourceColumn = requiredText(a, "source_column");
        String operation = requiredText(a, "operation").toLowerCase(Locale.ROOT);
        double value = requiredDouble(a, "value");
        if (!Set.of("add", "subtract", "multiply", "divide").contains(operation))
            throw new IllegalArgumentException("operation은 add, subtract, multiply, divide 중 하나여야 합니다.");
        if ("divide".equals(operation) && value == 0.0)
            throw new IllegalArgumentException("0으로 나눌 수 없습니다.");

        ArrayNode preview = json.createArrayNode();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader);
             Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                 StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            List<String> headers = new ArrayList<>(parser.getHeaderNames());
            validateHeaders.accept(headers);
            int sourceIndex = headers.indexOf(sourceColumn);
            if (sourceIndex < 0) throw new IllegalArgumentException("원본 열을 찾을 수 없습니다: " + sourceColumn);
            if (headers.contains(newColumn)) throw new IllegalArgumentException("새 열 이름이 이미 존재합니다: " + newColumn);
            if (headers.size() >= maxColumns) throw new IllegalArgumentException("CSV 열 수는 최대 256개로 제한됩니다.");
            headers.add(newColumn);
            printer.printRecord(headers);
            long rows = 0;
            for (CSVRecord record : parser) {
                checkCancellation.run();
                if (sourceIndex >= record.size()) throw new IllegalArgumentException("원본 열에 값이 없는 행이 있습니다.");
                String raw = record.get(sourceIndex).trim();
                double source;
                try { source = Double.parseDouble(raw); }
                catch (NumberFormatException e) { throw new IllegalArgumentException("원본 열에 숫자가 아닌 값이 있습니다: " + raw); }
                if (!Double.isFinite(source)) throw new IllegalArgumentException("원본 열에 유효하지 않은 숫자가 있습니다: " + raw);
                double calculated = switch (operation) {
                    case "add" -> source + value;
                    case "subtract" -> source - value;
                    case "multiply" -> source * value;
                    case "divide" -> source / value;
                    default -> throw new IllegalStateException("Unexpected operation");
                };
                if (!Double.isFinite(calculated)) throw new IllegalArgumentException("계산 결과가 유효한 숫자 범위를 벗어났습니다.");
                List<String> row = new ArrayList<>(headers.size());
                for (int i = 0; i < headers.size() - 1; i++) row.add(i < record.size() ? record.get(i) : "");
                row.add(Double.toString(calculated));
                printer.printRecord(row);
                if (preview.size() < 20) {
                    ObjectNode item = preview.addObject();
                    for (int i = 0; i < headers.size() - 1; i++) item.put(headers.get(i), row.get(i));
                    item.put(newColumn, calculated);
                }
                rows++;
            }
            printer.flush();
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("output_file", root.relativize(output).toString());
            result.put("output_rows", rows);
            result.set("output_columns", json.valueToTree(headers));
            result.put("new_column", newColumn);
            result.put("source_column", sourceColumn);
            result.put("operation", operation);
            result.put("value", value);
            result.set("preview", preview);
            return result;
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output);
            throw e;
        }
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || !value.isTextual() || value.asText().isBlank())
            throw new IllegalArgumentException(key + " 값이 필요합니다.");
        return value.asText();
    }

    private static double requiredDouble(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || !value.isNumber() || !Double.isFinite(value.asDouble()))
            throw new IllegalArgumentException(key + " 값은 유효한 숫자여야 합니다.");
        return value.asDouble();
    }
}
