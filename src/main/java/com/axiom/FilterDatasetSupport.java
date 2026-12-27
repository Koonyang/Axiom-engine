package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.Reader;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

final class FilterDatasetSupport {
    @FunctionalInterface
    interface OutputFileFactory {
        Path create(String name) throws IOException;
    }

    private FilterDatasetSupport() {}

    static ObjectNode filter(JsonNode a, Path input, Path root, ObjectMapper json,
                             OutputFileFactory outputFile, Runnable cancellationCheck,
                             java.util.function.Consumer<List<String>> headerValidator) throws IOException {
        List<JsonNode> conditions = new ArrayList<>();
        JsonNode supplied = a.path("conditions");
        if (supplied.isArray() && !supplied.isEmpty()) {
            if (supplied.size() > 20) throw new IllegalArgumentException("필터 조건은 최대 20개까지 지정할 수 있습니다.");
            supplied.forEach(conditions::add);
        } else {
            conditions.add(a);
        }
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);
        if (!Set.of("and", "or").contains(logic))
            throw new IllegalArgumentException("condition_logic은 and 또는 or이어야 합니다.");
        int previewLimit = a.has("preview_limit") ? a.path("preview_limit").asInt(-1) : 20;
        if (previewLimit < 0 || previewLimit > 20)
            throw new IllegalArgumentException("preview_limit은 0~20이어야 합니다.");
        boolean includePreview = a.path("include_preview").asBoolean(true) && previewLimit > 0;
        String responseFormat = a.path("response_format").asText("json").toLowerCase(Locale.ROOT);
        if (!Set.of("json", "csv").contains(responseFormat))
            throw new IllegalArgumentException("response_format은 json 또는 csv여야 합니다.");

        Path out = outputFile.create("filtered-" + UUID.randomUUID() + ".csv");
        CSVFormat inputFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        ArrayNode preview = json.createArrayNode();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = inputFormat.parse(reader);
             Writer writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            List<String> headers = parser.getHeaderNames();
            headerValidator.accept(headers);
            int[] indexes = new int[conditions.size()];
            String[] operators = new String[conditions.size()];
            String[] values = new String[conditions.size()];
            for (int i = 0; i < conditions.size(); i++) {
                JsonNode condition = conditions.get(i);
                String column = requiredText(condition, "column");
                indexes[i] = headers.indexOf(column);
                if (indexes[i] < 0) throw new IllegalArgumentException("열을 찾을 수 없습니다: " + column);
                operators[i] = requiredText(condition, "operator");
                values[i] = requiredText(condition, "value");
            }
            printer.printRecord(headers);
            long kept = 0;
            for (CSVRecord record : parser) {
                cancellationCheck.run();
                boolean matches = "and".equals(logic);
                for (int i = 0; i < conditions.size(); i++) {
                    boolean current = indexes[i] < record.size()
                        && CsvFilterSupport.matches(record.get(indexes[i]).trim(), operators[i], values[i]);
                    if ("and".equals(logic)) matches &= current;
                    else matches |= current;
                    if (("and".equals(logic) && !matches) || ("or".equals(logic) && matches)) break;
                }
                if (matches) {
                    printer.printRecord(record);
                    if (includePreview && preview.size() < previewLimit) {
                        ObjectNode item = preview.addObject();
                        for (int i = 0; i < headers.size(); i++)
                            item.put(headers.get(i), i < record.size() ? record.get(i) : "");
                    }
                    kept++;
                }
            }
            printer.flush();
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("output_file", root.relativize(out).toString());
            result.put("rows_kept", kept);
            result.put("output_rows", kept);
            result.set("output_columns", json.valueToTree(headers));
            result.put("condition_count", conditions.size());
            result.put("condition_logic", logic);
            result.put("preview_included", includePreview);
            if (includePreview) {
                result.put("preview_limit", previewLimit);
                result.set("preview", preview);
            }
            if ("csv".equals(responseFormat)) {
                StringWriter csv = new StringWriter();
                try (CSVPrinter summary = new CSVPrinter(csv, CSVFormat.DEFAULT)) {
                    summary.printRecord("success", "output_file", "rows_kept", "condition_count", "condition_logic");
                    summary.printRecord("true", root.relativize(out).toString(), kept, conditions.size(), logic);
                }
                result.put("__mcp_text", csv.toString());
            }
            return result;
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(out);
            throw e;
        }
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank())
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        return value.asText();
    }
}
