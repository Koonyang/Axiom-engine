package com.axiom;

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
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

final class AnalyzeDatasetSupport {
    @FunctionalInterface
    interface OutputFileFactory {
        Path create(String name) throws IOException;
    }

    private AnalyzeDatasetSupport() {}

    static ObjectNode analyze(Path input, Path root, ObjectMapper json, OutputFileFactory outputFile,
                              Runnable cancellationCheck, Consumer<List<String>> headerValidator) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(input, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> columns = parser.getHeaderNames();
            headerValidator.accept(columns);
            double[] sum = new double[columns.size()], min = new double[columns.size()], max = new double[columns.size()];
            long[] count = new long[columns.size()];
            Arrays.fill(min, Double.POSITIVE_INFINITY);
            Arrays.fill(max, Double.NEGATIVE_INFINITY);
            long rows = 0;
            for (CSVRecord record : parser) {
                cancellationCheck.run();
                rows++;
                for (int i = 0; i < Math.min(record.size(), columns.size()); i++) {
                    String raw = record.get(i).trim();
                    if (!mayBeNumeric(raw)) continue;
                    try {
                        double value = Double.parseDouble(raw);
                        if (!Double.isFinite(value)) continue;
                        sum[i] += value;
                        min[i] = Math.min(min[i], value);
                        max[i] = Math.max(max[i], value);
                        count[i]++;
                    } catch (NumberFormatException ignored) { }
                }
            }
            ArrayNode stats = json.createArrayNode();
            Path output = outputFile.create("analysis-" + java.util.UUID.randomUUID() + ".csv");
            try (Writer writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                 CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
                printer.printRecord("column", "count", "mean", "min", "max");
                for (int i = 0; i < columns.size(); i++) if (count[i] > 0) {
                    ObjectNode stat = stats.addObject();
                    stat.put("column", columns.get(i));
                    stat.put("count", count[i]);
                    stat.put("mean", sum[i] / count[i]);
                    stat.put("min", min[i]);
                    stat.put("max", max[i]);
                    printer.printRecord(columns.get(i), count[i], sum[i] / count[i], min[i], max[i]);
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(output);
                throw e;
            }
            ObjectNode result = json.createObjectNode();
            result.put("success", true);
            result.put("rows", rows);
            result.set("numeric_columns", stats);
            result.put("output_file", root.relativize(output).toString());
            result.put("output_rows", stats.size());
            result.set("output_columns", json.valueToTree(List.of("column", "count", "mean", "min", "max")));
            return result;
        }
    }

    private static boolean mayBeNumeric(String value) {
        if (value == null || value.isEmpty()) return false;
        char first = value.charAt(0);
        return (first >= '0' && first <= '9') || first == '+' || first == '-' || first == '.';
    }
}
