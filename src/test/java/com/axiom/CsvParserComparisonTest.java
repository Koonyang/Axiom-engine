package com.axiom;

import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CsvParserComparisonTest {
    @TempDir
    Path tempDir;

    @Test
    void univocityMatchesCommonsCsvAndReportsScanBenchmark() throws Exception {
        Path csv = tempDir.resolve("parser-benchmark.csv");
        createFixture(csv, 100_000);

        Result commons = parseCommons(csv);
        Result univocity = parseUnivocity(csv);
        assertArrayEquals(commons.headers, univocity.headers);
        assertEquals(commons.rows, univocity.rows);
        assertEquals(commons.checksum, univocity.checksum);
        assertTrue(Files.size(csv) >= 5L * 1024 * 1024, "fixture should be large enough to expose parser costs");

        // Warm both implementations before collecting alternating measurements.
        parseCommons(csv);
        parseUnivocity(csv);
        final int rounds = 10;
        long[] commonsNanos = new long[rounds];
        long[] univocityNanos = new long[rounds];
        for (int i = 0; i < rounds; i++) {
            if ((i & 1) == 0) {
                long start = System.nanoTime();
                assertEquals(commons.checksum, parseCommons(csv).checksum);
                commonsNanos[i] = System.nanoTime() - start;
                start = System.nanoTime();
                assertEquals(univocity.checksum, parseUnivocity(csv).checksum);
                univocityNanos[i] = System.nanoTime() - start;
            } else {
                long start = System.nanoTime();
                assertEquals(univocity.checksum, parseUnivocity(csv).checksum);
                univocityNanos[i] = System.nanoTime() - start;
                start = System.nanoTime();
                assertEquals(commons.checksum, parseCommons(csv).checksum);
                commonsNanos[i] = System.nanoTime() - start;
            }
        }
        System.out.printf(
            "CSV_PARSER_COMPARE bytes=%d rows=%d rounds=%d commons_ms=%s univocity_ms=%s%n",
            Files.size(csv), commons.rows, rounds, toMillis(commonsNanos), toMillis(univocityNanos));
    }

    private static void createFixture(Path file, int rowCount) throws Exception {
        try (BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8);
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)) {
            printer.printRecord("id", "department", "score", "description");
            for (int i = 0; i < rowCount; i++) {
                String description = switch (i % 101) {
                    case 0 -> "quoted, comma and \"escaped\" quote";
                    case 1 -> "multiline first line\nmultiline second line";
                    default -> "ordinary description " + (i % 997);
                };
                printer.printRecord(i, "department-" + (i % 10), (i % 10000) + ".25", description);
            }
        }
    }

    private static Result parseCommons(Path file) throws Exception {
        long checksum = 1;
        long rows = 0;
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            String[] headers = parser.getHeaderNames().toArray(String[]::new);
            for (CSVRecord record : parser) {
                rows++;
                for (int i = 0; i < record.size(); i++) checksum = 31 * checksum + record.get(i).hashCode();
            }
            return new Result(headers, rows, checksum);
        }
    }

    private static Result parseUnivocity(Path file) throws Exception {
        CsvParserSettings settings = new CsvParserSettings();
        settings.setHeaderExtractionEnabled(true);
        settings.setLineSeparatorDetectionEnabled(true);
        settings.setSkipEmptyLines(true);
        settings.setReadInputOnSeparateThread(false);
        settings.setInputBufferSize(64 * 1024);
        CsvParser parser = new CsvParser(settings);
        long checksum = 1;
        long rows = 0;
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            parser.beginParsing(reader);
            String[] headers = parser.getContext().headers();
            String[] record;
            while ((record = parser.parseNext()) != null) {
                rows++;
                for (String value : record) checksum = 31 * checksum + value.hashCode();
            }
            return new Result(headers, rows, checksum);
        } finally {
            parser.stopParsing();
        }
    }

    private static String toMillis(long[] values) {
        return Arrays.stream(values).mapToObj(value -> String.format("%.2f", value / 1_000_000.0))
            .toList().toString();
    }

    private record Result(String[] headers, long rows, long checksum) { }
}
