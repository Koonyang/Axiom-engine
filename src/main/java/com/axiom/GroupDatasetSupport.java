package com.axiom;

import static com.axiom.GroupAggregationSupport.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

final class GroupDatasetSupport {
    private GroupDatasetSupport() {}
    @FunctionalInterface interface OutputFileResolver { Path resolve(String name) throws IOException; }

    static ObjectNode groupDataset(JsonNode a, Path file, Path root, ObjectMapper json,
            OutputFileResolver outputFileResolver, java.util.function.Consumer<List<String>> validateCsvHeaders,
            Runnable checkCancellation) throws IOException {
        long executionStarted = System.nanoTime();
        String groupColumn = ToolArgumentSupport.requiredText(a, "group_column");
        boolean multi = a.path("aggregations").isArray();
        String responseFormat = a.path("response_format").asText("json").trim().toLowerCase(Locale.ROOT);
        if (!Set.of("json", "compact").contains(responseFormat)) {
            throw new IllegalArgumentException("response_format은 json 또는 compact여야 합니다.");
        }
        boolean hasDecimalPlaces = a.has("decimal_places");
        int decimalPlaces = hasDecimalPlaces ? a.path("decimal_places").asInt(-1) : -1;
        if (hasDecimalPlaces && (decimalPlaces < 0 || decimalPlaces > 12)) {
            throw new IllegalArgumentException("decimal_places는 0~12 범위의 정수여야 합니다.");
        }
        List<GroupAggregation> aggregations = new ArrayList<>();
        if (multi) {
            JsonNode requested = a.path("aggregations");
            if (requested.isEmpty() || requested.size() > 10) {
                throw new IllegalArgumentException("aggregations는 1~10개의 집계를 지정해야 합니다.");
            }
            for (JsonNode item : requested) {
                String operation = ToolArgumentSupport.requiredText(item, "operation").toLowerCase(Locale.ROOT);
                String numericColumn = item.path("numeric_column").asText("").trim();
                if (!Set.of("count", "sum", "mean", "min", "max").contains(operation)) {
                    throw new IllegalArgumentException("지원 연산: count, sum, mean, min, max");
                }
                if (!"count".equals(operation) && numericColumn.isBlank()) {
                    throw new IllegalArgumentException("count 이외의 연산에는 numeric_column이 필요합니다.");
                }
                String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
                aggregations.add(new GroupAggregation(operation, numericColumn, outputName));
            }
        } else {
            String operation = ToolArgumentSupport.requiredText(a, "operation").toLowerCase(Locale.ROOT);
            String numericColumn = a.path("numeric_column").asText("").trim();
            if (!Set.of("count", "sum", "mean", "min", "max").contains(operation)) {
                throw new IllegalArgumentException("지원 연산: count, sum, mean, min, max");
            }
            if (!"count".equals(operation) && numericColumn.isBlank()) {
                throw new IllegalArgumentException("count 이외의 연산에는 numeric_column이 필요합니다.");
            }
            aggregations.add(new GroupAggregation(operation, numericColumn, "value"));
        }
        Set<String> outputNames = new HashSet<>();
        for (GroupAggregation aggregation : aggregations) {
            if (!outputNames.add(aggregation.outputName)) {
                throw new IllegalArgumentException("중복된 집계 결과 열 이름입니다: " + aggregation.outputName);
            }
        }

        boolean includeProfile = a.path("include_profile").asBoolean(false);
        long scanStarted = includeProfile ? System.nanoTime() : 0L;
        double scanAndAggregateMs = 0.0;
        double resultMaterializationMs = 0.0;
        double outputWriteMs = 0.0;
        long responseBuildStarted = 0L;
        ScanPhaseMetrics scanMetrics = new ScanPhaseMetrics();
        try (CsvReadSupport.ProfiledCsvReader parser = new CsvReadSupport.ProfiledCsvReader(file, includeProfile)) {
            List<String> headers = parser.headers();
            validateCsvHeaders.accept(headers);
            int groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);
            for (GroupAggregation aggregation : aggregations) {
                aggregation.valueIndex = aggregation.numericColumn.isBlank()
                    ? -1 : headers.indexOf(aggregation.numericColumn);
                if (!"count".equals(aggregation.operation) && aggregation.valueIndex < 0) {
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + aggregation.numericColumn);
                }
            }

            final int maxGroups = 1000;
            Map<String, GroupAccumulator> groups = new LinkedHashMap<>();
            long rows = 0;
            String[] record;
            while ((record = parser.nextRecord()) != null) {
                long rowStarted = includeProfile ? System.nanoTime() : 0L;
                long numericStartedTotal = scanMetrics.numericConversionNanos;
                long aggregationStartedTotal = scanMetrics.aggregationNanos;
                checkCancellation.run();
                rows++;
                String key = groupIndex < record.length ? record[groupIndex] : "";
                GroupAccumulator acc = groups.get(key);
                if (acc == null) {
                    if (groups.size() >= maxGroups) {
                        throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    }
                    acc = new GroupAccumulator();
                    groups.put(key, acc);
                }
                acc.rows++;
                for (GroupAggregation aggregation : aggregations) {
                    if (aggregation.valueIndex < 0 || aggregation.valueIndex >= record.length) continue;
                    try {
                        long numericStarted = includeProfile ? System.nanoTime() : 0L;
                        String numericText = record[aggregation.valueIndex];
                        if (numericText == null || numericText.isBlank()) continue;
                        double value = Double.parseDouble(numericText.trim());
                        if (includeProfile) scanMetrics.numericConversionNanos += System.nanoTime() - numericStarted;
                        if (Double.isFinite(value)) {
                            long aggregationStarted = includeProfile ? System.nanoTime() : 0L;
                            NumericAccumulator metric = acc.metrics.computeIfAbsent(
                                aggregation.outputName, ignored -> new NumericAccumulator(hasDecimalPlaces));
                            metric.add(value, hasDecimalPlaces);
                            if (includeProfile) scanMetrics.aggregationNanos += System.nanoTime() - aggregationStarted;
                        }
                    } catch (NumberFormatException ignored) { }
                }
                if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted
                    - (scanMetrics.numericConversionNanos - numericStartedTotal)
                    - (scanMetrics.aggregationNanos - aggregationStartedTotal));
            }

            if (includeProfile) {
                scanAndAggregateMs = (System.nanoTime() - scanStarted) / 1_000_000.0;
                scanMetrics.fileReadNanos = parser.readNanos();
                scanMetrics.csvParseNanos = Math.max(0L, System.nanoTime() - scanStarted
                    - scanMetrics.fileReadNanos - scanMetrics.rowProcessingNanos
                    - scanMetrics.numericConversionNanos - scanMetrics.aggregationNanos);
            }
            long materializationStarted = includeProfile ? System.nanoTime() : 0L;
            ArrayNode results = json.createArrayNode();
            List<String> outputColumns = new ArrayList<>();
            outputColumns.add(groupColumn);
            if (multi) {
                for (GroupAggregation aggregation : aggregations) outputColumns.add(aggregation.outputName);
            } else {
                outputColumns.add("value");
            }
            for (Map.Entry<String, GroupAccumulator> entry : groups.entrySet()) {
                GroupAccumulator acc = entry.getValue();
                boolean hasAnyNumericValues = aggregations.stream()
                    .filter(item -> !"count".equals(item.operation))
                    .anyMatch(item -> acc.metrics.containsKey(item.outputName)
                        && acc.metrics.get(item.outputName).count > 0);
                if (!multi && !"count".equals(aggregations.get(0).operation) && !hasAnyNumericValues) continue;
                ObjectNode item = results.addObject();
                item.put("group", entry.getKey());
                for (GroupAggregation aggregation : aggregations) {
                    if ("count".equals(aggregation.operation)) {
                        item.put(multi ? aggregation.outputName : "value", acc.rows);
                        continue;
                    }
                    NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                    if (metric == null || metric.count == 0) {
                        if (multi) item.putNull(aggregation.outputName);
                        continue;
                    }
                    double value = switch (aggregation.operation) {
                        case "sum" -> metric.sum;
                        case "mean" -> metric.sum / metric.count;
                        case "min" -> metric.min;
                        case "max" -> metric.max;
                        default -> throw new IllegalStateException("Unexpected operation");
                    };
                    if (!Double.isFinite(value)) {
                        throw new IllegalArgumentException("집계 결과가 유효한 숫자 범위를 벗어났습니다.");
                    }
                    if (decimalPlaces >= 0) {
                        value = roundedAggregate(metric, aggregation.operation, decimalPlaces);
                    }
                    item.put(multi ? aggregation.outputName : "value", value);
                    if (!multi) item.put("numeric_count", metric.count);
                }
            }

            if (includeProfile) resultMaterializationMs = (System.nanoTime() - materializationStarted) / 1_000_000.0;
            long outputWriteStarted = includeProfile ? System.nanoTime() : 0L;
            Path output = outputFileResolver.resolve("grouped-" + UUID.randomUUID() + ".csv");
            try (Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
                printer.printRecord(outputColumns);
                for (JsonNode item : results) {
                    checkCancellation.run();
                    List<String> row = new ArrayList<>();
                    row.add(item.path("group").asText());
                    for (int i = 1; i < outputColumns.size(); i++) {
                        JsonNode value = item.get(multi ? outputColumns.get(i) : "value");
                        row.add(value == null || value.isNull() ? "" : value.asText());
                    }
                    printer.printRecord(row);
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(output);
                throw e;
            }

            if (includeProfile) outputWriteMs = (System.nanoTime() - outputWriteStarted) / 1_000_000.0;
            responseBuildStarted = includeProfile ? System.nanoTime() : 0L;
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("rows_processed", rows);
            result.put("group_count", groups.size());
            if (multi) {
                ArrayNode descriptions = result.putArray("aggregations");
                for (GroupAggregation aggregation : aggregations) {
                    ObjectNode description = descriptions.addObject();
                    description.put("operation", aggregation.operation);
                    if (!aggregation.numericColumn.isBlank()) description.put("numeric_column", aggregation.numericColumn);
                    description.put("output_column", aggregation.outputName);
                }
            } else {
                result.put("operation", aggregations.get(0).operation);
            }
            result.put("output_file", root.relativize(output).toString());
            result.put("output_rows", results.size());
            if ("compact".equals(responseFormat)) {
                result.set("columns", json.valueToTree(outputColumns));
                ArrayNode compactRows = result.putArray("rows");
                for (JsonNode group : results) {
                    ArrayNode row = compactRows.addArray();
                    row.add(group.path("group").asText());
                    for (int i = 1; i < outputColumns.size(); i++) {
                        JsonNode value = group.get(multi ? outputColumns.get(i) : "value");
                        if (value == null || value.isNull()) row.addNull();
                        else row.add(value);
                    }
                }
            } else {
                result.set("groups", results);
                result.set("output_columns", json.valueToTree(outputColumns));
            }
            if (includeProfile) {
                ObjectNode profile = result.putObject("profile_ms");
                profile.put("scan_and_aggregate", scanAndAggregateMs);
                scanMetrics.writeTo(profile);
                profile.put("result_materialization", resultMaterializationMs);
                profile.put("output_write", outputWriteMs);
                profile.put("response_build", (System.nanoTime() - responseBuildStarted) / 1_000_000.0);
            }
            result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
            return result;
        }
    }

    static final class ScanPhaseMetrics {
        long fileReadNanos;
        long csvParseNanos;
        long rowProcessingNanos;
        long numericConversionNanos;
        long aggregationNanos;
        void writeTo(ObjectNode profile) {
            profile.put("file_read", fileReadNanos / 1_000_000.0);
            profile.put("csv_parse", csvParseNanos / 1_000_000.0);
            profile.put("row_processing", rowProcessingNanos / 1_000_000.0);
            profile.put("numeric_conversion", numericConversionNanos / 1_000_000.0);
            profile.put("aggregation", aggregationNanos / 1_000_000.0);
        }
    }
}
