package com.axiom;

import static com.axiom.GroupAggregationSupport.*;
import static com.axiom.CsvFilterSupport.matches;
import static com.axiom.Main.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Pipeline dataset execution, including in-memory and streaming grouped paths. */
final class PipelineDatasetSupport {
    private PipelineDatasetSupport() {}

    static ObjectNode pipelineDataset(JsonNode a) throws IOException {
        long executionStarted = System.nanoTime();
        Path input = readableDatasetFile(requiredText(a, "file"));
        requireCsvSize(input);
        JsonNode filters = a.path("filters");
        JsonNode group = a.path("group");
        JsonNode sort = a.path("sort");
        if ((!filters.isArray() || filters.isEmpty()) && !group.isObject() && !sort.isObject()) {
            throw new IllegalArgumentException("filters, group, sort 중 하나 이상을 지정해야 합니다.");
        }
        if (filters.isArray() && filters.size() > 20) {
            throw new IllegalArgumentException("필터 조건은 최대 20개까지 지정할 수 있습니다.");
        }
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);
        if (!Set.of("and", "or").contains(logic)) throw new IllegalArgumentException("condition_logic은 and 또는 or이어야 합니다.");
        if (group.isObject()) return pipelineDatasetStreamingGroup(a, executionStarted);

        List<String> headers;
        List<String[]> rows = new ArrayList<>();
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            headers = parser.getHeaderNames();
            validateCsvHeaders(headers);
            for (CSVRecord record : parser) {
                checkCancellation();
                String[] row = new String[headers.size()];
                for (int i = 0; i < row.length; i++) row[i] = i < record.size() ? record.get(i) : "";
                rows.add(row);
                if (rows.size() > 250_000 || (long) rows.size() * headers.size() > 5_000_000)
                    throw new IllegalArgumentException("pipeline_dataset 메모리 한도를 초과했습니다(최대 250,000행, 5,000,000셀). 더 큰 파일은 개별 도구를 사용하세요.");
            }
        }
        long inputRows = rows.size();
        ArrayNode steps = JSON.createArrayNode();

        if (filters.isArray() && !filters.isEmpty()) {
            int[] indexes = new int[filters.size()];
            String[] operators = new String[filters.size()];
            String[] values = new String[filters.size()];
            for (int i = 0; i < filters.size(); i++) {
                JsonNode condition = filters.get(i);
                indexes[i] = headers.indexOf(requiredText(condition, "column"));
                if (indexes[i] < 0) throw new IllegalArgumentException("필터 열을 찾을 수 없습니다.");
                operators[i] = requiredText(condition, "operator");
                values[i] = requiredText(condition, "value");
            }
            List<String[]> kept = new ArrayList<>(rows.size());
            for (String[] row : rows) {
                checkCancellation();
                boolean match = "and".equals(logic);
                for (int i = 0; i < indexes.length; i++) {
                    boolean current = matches(row[indexes[i]].trim(), operators[i], values[i]);
                    if ("and".equals(logic)) match &= current; else match |= current;
                    if (("and".equals(logic) && !match) || ("or".equals(logic) && match)) break;
                }
                if (match) kept.add(row);
            }
            rows = kept;
            ObjectNode step = steps.addObject();
            step.put("name", "filter"); step.put("input_rows", inputRows); step.put("output_rows", rows.size());
        }

        if (group.isObject()) {
            String groupColumn = requiredText(group, "group_column");
            int groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);
            JsonNode requested = group.path("aggregations");
            if (!requested.isArray() || requested.isEmpty() || requested.size() > 10)
                throw new IllegalArgumentException("group.aggregations는 1~10개여야 합니다.");
            List<GroupAggregation> aggregations = new ArrayList<>();
            Set<String> outputNames = new HashSet<>();
            for (JsonNode item : requested) {
                String operation = requiredText(item, "operation").toLowerCase(Locale.ROOT);
                String numericColumn = item.path("numeric_column").asText("").trim();
                if (!Set.of("count", "sum", "mean", "min", "max").contains(operation))
                    throw new IllegalArgumentException("지원 집계: count, sum, mean, min, max");
                if (!"count".equals(operation) && numericColumn.isBlank())
                    throw new IllegalArgumentException("count 외 집계에는 numeric_column이 필요합니다.");
                String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
                if (!outputNames.add(outputName)) throw new IllegalArgumentException("중복 집계 열: " + outputName);
                GroupAggregation aggregation = new GroupAggregation(operation, numericColumn, outputName);
                aggregation.valueIndex = numericColumn.isBlank() ? -1 : headers.indexOf(numericColumn);
                if (!"count".equals(operation) && aggregation.valueIndex < 0)
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + numericColumn);
                aggregations.add(aggregation);
            }
            int decimals = group.has("decimal_places") ? group.path("decimal_places").asInt(-1) : -1;
            if (group.has("decimal_places") && (decimals < 0 || decimals > 12))
                throw new IllegalArgumentException("decimal_places는 0~12 범위여야 합니다.");
            Map<String, GroupAccumulator> grouped = new LinkedHashMap<>();
            for (String[] row : rows) {
                checkCancellation();
                String key = row[groupIndex];
                GroupAccumulator acc = grouped.get(key);
                if (acc == null) {
                    if (grouped.size() >= 1000) throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    acc = new GroupAccumulator();
                    grouped.put(key, acc);
                }
                acc.rows++;
                for (GroupAggregation aggregation : aggregations) {
                    if (aggregation.valueIndex < 0) continue;
                    try {
                        double value = Double.parseDouble(row[aggregation.valueIndex].trim());
                        if (!Double.isFinite(value)) continue;
                        NumericAccumulator metric = acc.metrics.computeIfAbsent(aggregation.outputName, ignored -> new NumericAccumulator(decimals >= 0));
                        metric.add(value, decimals >= 0);
                    } catch (NumberFormatException ignored) { }
                }
            }
            List<String> groupedHeaders = new ArrayList<>(); groupedHeaders.add(groupColumn);
            for (GroupAggregation aggregation : aggregations) groupedHeaders.add(aggregation.outputName);
            List<String[]> groupedRows = new ArrayList<>(grouped.size());
            for (Map.Entry<String, GroupAccumulator> entry : grouped.entrySet()) {
                String[] row = new String[groupedHeaders.size()];
                row[0] = entry.getKey();
                for (int i = 0; i < aggregations.size(); i++) {
                    GroupAggregation aggregation = aggregations.get(i);
                    GroupAccumulator acc = entry.getValue();
                    if ("count".equals(aggregation.operation)) row[i + 1] = Long.toString(acc.rows);
                    else {
                        NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                        if (metric == null || metric.count == 0) row[i + 1] = "";
                        else {
                            double value = switch (aggregation.operation) {
                                case "sum" -> metric.sum;
                                case "mean" -> metric.sum / metric.count;
                                case "min" -> metric.min;
                                case "max" -> metric.max;
                                default -> throw new IllegalStateException("Unsupported aggregation");
                            };
                            if (decimals >= 0) value = roundedAggregate(metric, aggregation.operation, decimals);
                            row[i + 1] = Double.toString(value);
                        }
                    }
                }
                groupedRows.add(row);
            }
            ObjectNode step = steps.addObject();
            step.put("name", "group"); step.put("input_rows", rows.size()); step.put("output_rows", groupedRows.size());
            rows = groupedRows; headers = groupedHeaders;
        }

        if (sort.isObject()) {
            String column = requiredText(sort, "column");
            String sortType = requiredText(sort, "sort_type").toLowerCase(Locale.ROOT);
            String order = requiredText(sort, "order").toLowerCase(Locale.ROOT);
            if (!Set.of("text", "numeric").contains(sortType) || !Set.of("asc", "desc").contains(order))
                throw new IllegalArgumentException("sort_type 또는 order가 올바르지 않습니다.");
            int index = headers.indexOf(column);
            if (index < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
            if ("numeric".equals(sortType)) for (String[] row : rows) parseFiniteSortNumber(row[index]);
            final int sortIndex = index;
            rows.sort((left, right) -> compareSortValues(left[sortIndex], right[sortIndex], sortType, order));
            ObjectNode step = steps.addObject();
            step.put("name", "sort"); step.put("input_rows", rows.size()); step.put("output_rows", rows.size());
        }

        Path output = outputFile("pipeline-" + UUID.randomUUID() + ".csv");
        try (Writer writer = new BufferedWriter(Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), 64 * 1024);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            printer.printRecord(headers);
            for (String[] row : rows) { checkCancellation(); printer.printRecord((Object[]) row); }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output); throw e;
        }
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.put("input_rows", inputRows);
        result.put("output_rows", rows.size());
        result.put("output_file", ROOT.relativize(output).toString());
        result.set("columns", JSON.valueToTree(headers));
        result.set("steps", steps);
        ArrayNode preview = result.putArray("preview");
        for (int i = 0; i < Math.min(10, rows.size()); i++) {
            ArrayNode row = preview.addArray();
            for (String value : rows.get(i)) row.add(value);
        }
        result.put("preview_rows", preview.size());
        result.put("pipeline_mode", "in_memory_single_read_single_write");
        result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
        return result;
    }


    /**
     * Grouped pipelines can aggregate directly while parsing the input CSV.
     * This avoids retaining every source row and allocating a second filtered
     * row list when the pipeline contains filter -> group -> optional sort.
     */
    private static ObjectNode pipelineDatasetStreamingGroup(JsonNode a, long executionStarted) throws IOException {
        Path input = readableDatasetFile(requiredText(a, "file"));
        JsonNode filters = a.path("filters");
        JsonNode group = a.path("group");
        JsonNode sort = a.path("sort");
        String logic = a.path("condition_logic").asText("and").toLowerCase(Locale.ROOT);

        List<String> headers;
        List<int[]> filterIndexes = new ArrayList<>();
        List<String> operators = new ArrayList<>();
        List<String> values = new ArrayList<>();
        List<GroupAggregation> aggregations = new ArrayList<>();
        String groupColumn = requiredText(group, "group_column");
        int groupIndex;
        int decimals = group.has("decimal_places") ? group.path("decimal_places").asInt(-1) : -1;
        if (group.has("decimal_places") && (decimals < 0 || decimals > 12))
            throw new IllegalArgumentException("decimal_places는 0~12 범위여야 합니다.");

        JsonNode requested = group.path("aggregations");
        if (!requested.isArray() || requested.isEmpty() || requested.size() > 10)
            throw new IllegalArgumentException("group.aggregations는 1~10개여야 합니다.");
        Set<String> outputNames = new HashSet<>();
        for (JsonNode item : requested) {
            String operation = requiredText(item, "operation").toLowerCase(Locale.ROOT);
            String numericColumn = item.path("numeric_column").asText("").trim();
            if (!Set.of("count", "sum", "mean", "min", "max").contains(operation))
                throw new IllegalArgumentException("지원 집계: count, sum, mean, min, max");
            if (!"count".equals(operation) && numericColumn.isBlank())
                throw new IllegalArgumentException("count 외 집계에는 numeric_column이 필요합니다.");
            String outputName = "count".equals(operation) ? "count" : numericColumn + "_" + operation;
            if (!outputNames.add(outputName)) throw new IllegalArgumentException("중복 집계 열: " + outputName);
            aggregations.add(new GroupAggregation(operation, numericColumn, outputName));
        }

        Map<String, GroupAccumulator> grouped = new LinkedHashMap<>();
        long inputRows = 0;
        long filteredRows = 0;
        boolean includeProfile = a.path("include_profile").asBoolean(false);
        long scanStarted = includeProfile ? System.nanoTime() : 0L;
        double scanAndAggregateMs = 0.0;
        double resultMaterializationMs = 0.0;
        double sortMs = 0.0;
        double outputWriteMs = 0.0;
        GroupDatasetSupport.ScanPhaseMetrics scanMetrics = new GroupDatasetSupport.ScanPhaseMetrics();
        try (CsvReadSupport.ProfiledCsvReader parser = new CsvReadSupport.ProfiledCsvReader(input, includeProfile)) {
            headers = parser.headers();
            validateCsvHeaders(headers);
            groupIndex = headers.indexOf(groupColumn);
            if (groupIndex < 0) throw new IllegalArgumentException("그룹 열을 찾을 수 없습니다: " + groupColumn);

            for (GroupAggregation aggregation : aggregations) {
                aggregation.valueIndex = aggregation.numericColumn.isBlank()
                    ? -1 : headers.indexOf(aggregation.numericColumn);
                if (!"count".equals(aggregation.operation) && aggregation.valueIndex < 0)
                    throw new IllegalArgumentException("숫자 열을 찾을 수 없습니다: " + aggregation.numericColumn);
            }

            boolean hasFilters = filters.isArray() && !filters.isEmpty();
            if (hasFilters) {
                for (JsonNode condition : filters) {
                    String column = requiredText(condition, "column");
                    int index = headers.indexOf(column);
                    if (index < 0) throw new IllegalArgumentException("필터 열을 찾을 수 없습니다: " + column);
                    filterIndexes.add(new int[] { index });
                    operators.add(requiredText(condition, "operator"));
                    values.add(requiredText(condition, "value"));
                }
            }

            String[] record;
            while ((record = parser.nextRecord()) != null) {
                long rowStarted = includeProfile ? System.nanoTime() : 0L;
                long numericStartedTotal = scanMetrics.numericConversionNanos;
                long aggregationStartedTotal = scanMetrics.aggregationNanos;
                checkCancellation();
                inputRows++;
                if (inputRows > 250_000 || inputRows * headers.size() > 5_000_000)
                    throw new IllegalArgumentException("pipeline_dataset 메모리 한도를 초과했습니다(최대 250,000행, 5,000,000셀). 더 큰 파일은 개별 도구를 사용하세요.");

                boolean matches = true;
                if (hasFilters) {
                    matches = "and".equals(logic);
                    for (int i = 0; i < filterIndexes.size(); i++) {
                        int index = filterIndexes.get(i)[0];
                        boolean current = index < record.length
                            && matches(record[index].trim(), operators.get(i), values.get(i));
                        if ("and".equals(logic)) matches &= current;
                        else matches |= current;
                        if (("and".equals(logic) && !matches) || ("or".equals(logic) && matches)) break;
                    }
                }
                if (!matches) {
                    if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted);
                    continue;
                }
                filteredRows++;

                String key = groupIndex < record.length ? record[groupIndex] : "";
                GroupAccumulator acc = grouped.get(key);
                if (acc == null) {
                    if (grouped.size() >= 1000)
                        throw new IllegalArgumentException("그룹 수는 최대 1000개로 제한됩니다.");
                    acc = new GroupAccumulator();
                    grouped.put(key, acc);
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
                        if (!Double.isFinite(value)) continue;
                        long aggregationStarted = includeProfile ? System.nanoTime() : 0L;
                        NumericAccumulator metric = acc.metrics.computeIfAbsent(
                            aggregation.outputName, ignored -> new NumericAccumulator(decimals >= 0));
                        metric.add(value, decimals >= 0);
                        if (includeProfile) scanMetrics.aggregationNanos += System.nanoTime() - aggregationStarted;
                    } catch (NumberFormatException ignored) { }
                }
                if (includeProfile) scanMetrics.rowProcessingNanos += Math.max(0L, System.nanoTime() - rowStarted
                    - (scanMetrics.numericConversionNanos - numericStartedTotal)
                    - (scanMetrics.aggregationNanos - aggregationStartedTotal));
            }
            if (includeProfile) scanMetrics.fileReadNanos = parser.readNanos();
        }

        if (includeProfile) {
            scanAndAggregateMs = (System.nanoTime() - scanStarted) / 1_000_000.0;
            scanMetrics.csvParseNanos = Math.max(0L, System.nanoTime() - scanStarted
                - scanMetrics.fileReadNanos - scanMetrics.rowProcessingNanos
                - scanMetrics.numericConversionNanos - scanMetrics.aggregationNanos);
        }
        long materializationStarted = includeProfile ? System.nanoTime() : 0L;
        ArrayNode steps = JSON.createArrayNode();
        if (filters.isArray() && !filters.isEmpty()) {
            ObjectNode step = steps.addObject();
            step.put("name", "filter");
            step.put("input_rows", inputRows);
            step.put("output_rows", filteredRows);
        }

        List<String> outputHeaders = new ArrayList<>();
        outputHeaders.add(groupColumn);
        for (GroupAggregation aggregation : aggregations) outputHeaders.add(aggregation.outputName);
        List<String[]> rows = new ArrayList<>(grouped.size());
        for (Map.Entry<String, GroupAccumulator> entry : grouped.entrySet()) {
            String[] row = new String[outputHeaders.size()];
            row[0] = entry.getKey();
            GroupAccumulator acc = entry.getValue();
            for (int i = 0; i < aggregations.size(); i++) {
                GroupAggregation aggregation = aggregations.get(i);
                if ("count".equals(aggregation.operation)) {
                    row[i + 1] = Long.toString(acc.rows);
                    continue;
                }
                NumericAccumulator metric = acc.metrics.get(aggregation.outputName);
                if (metric == null || metric.count == 0) {
                    row[i + 1] = "";
                    continue;
                }
                double value = switch (aggregation.operation) {
                    case "sum" -> metric.sum;
                    case "mean" -> metric.sum / metric.count;
                    case "min" -> metric.min;
                    case "max" -> metric.max;
                    default -> throw new IllegalStateException("Unsupported aggregation");
                };
                if (decimals >= 0) value = roundedAggregate(metric, aggregation.operation, decimals);
                if (!Double.isFinite(value))
                    throw new IllegalArgumentException("집계 결과가 유효한 숫자 범위를 벗어났습니다.");
                row[i + 1] = Double.toString(value);
            }
            rows.add(row);
        }
        ObjectNode groupStep = steps.addObject();
        groupStep.put("name", "group");
        groupStep.put("input_rows", filteredRows);
        groupStep.put("output_rows", rows.size());

        if (includeProfile) resultMaterializationMs = (System.nanoTime() - materializationStarted) / 1_000_000.0;
        if (sort.isObject()) {
            long sortStarted = includeProfile ? System.nanoTime() : 0L;
            String column = requiredText(sort, "column");
            String sortType = requiredText(sort, "sort_type").toLowerCase(Locale.ROOT);
            String order = requiredText(sort, "order").toLowerCase(Locale.ROOT);
            if (!Set.of("text", "numeric").contains(sortType) || !Set.of("asc", "desc").contains(order))
                throw new IllegalArgumentException("sort_type 또는 order가 올바르지 않습니다.");
            int sortIndex = outputHeaders.indexOf(column);
            if (sortIndex < 0) throw new IllegalArgumentException("정렬 열을 찾을 수 없습니다: " + column);
            if ("numeric".equals(sortType)) for (String[] row : rows) parseFiniteSortNumber(row[sortIndex]);
            final int index = sortIndex;
            rows.sort((left, right) -> compareSortValues(left[index], right[index], sortType, order));
            ObjectNode sortStep = steps.addObject();
            sortStep.put("name", "sort");
            sortStep.put("input_rows", rows.size());
            sortStep.put("output_rows", rows.size());
            if (includeProfile) sortMs = (System.nanoTime() - sortStarted) / 1_000_000.0;
        }

        long outputWriteStarted = includeProfile ? System.nanoTime() : 0L;
        Path output = outputFile("pipeline-" + UUID.randomUUID() + ".csv");
        try (Writer writer = new BufferedWriter(Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), 64 * 1024);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            printer.printRecord(outputHeaders);
            for (String[] row : rows) {
                checkCancellation();
                printer.printRecord((Object[]) row);
            }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(output);
            throw e;
        }

        if (includeProfile) outputWriteMs = (System.nanoTime() - outputWriteStarted) / 1_000_000.0;
        long responseBuildStarted = includeProfile ? System.nanoTime() : 0L;
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.put("input_rows", inputRows);
        result.put("output_rows", rows.size());
        result.put("output_file", ROOT.relativize(output).toString());
        result.set("columns", JSON.valueToTree(outputHeaders));
        result.set("steps", steps);
        ArrayNode preview = result.putArray("preview");
        for (int i = 0; i < Math.min(10, rows.size()); i++) {
            ArrayNode row = preview.addArray();
            for (String value : rows.get(i)) row.add(value);
        }
        result.put("preview_rows", preview.size());
        result.put("pipeline_mode", "streaming_group_single_read_single_write");
        if (includeProfile) {
            ObjectNode profile = result.putObject("profile_ms");
            profile.put("scan_filter_aggregate", scanAndAggregateMs);
            scanMetrics.writeTo(profile);
            profile.put("result_materialization", resultMaterializationMs);
            profile.put("sort", sortMs);
            profile.put("output_write", outputWriteMs);
            profile.put("response_build", (System.nanoTime() - responseBuildStarted) / 1_000_000.0);
        }
        result.put("execution_ms", (System.nanoTime() - executionStarted) / 1_000_000.0);
        return result;
    }


}
