package com.axiom;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

final class SortValidationSupport {
    private SortValidationSupport() {}

    static boolean isSortedCsv(Path file, String column, String sortType, String order,
                               Runnable cancellationCheck) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            int index = headers.indexOf(column);
            if (index < 0) return false;
            String previous = null;
            for (CSVRecord record : parser) {
                cancellationCheck.run();
                String current = index < record.size() ? record.get(index) : "";
                if ("numeric".equals(sortType)) SortValueSupport.parseFiniteNumber(current);
                if (previous != null && SortValueSupport.compare(previous, current, sortType, order) > 0) return false;
                previous = current;
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static boolean isStableNumericCsv(Path file, String keyColumn, String sequenceColumn,
                                      String order, Runnable cancellationCheck) throws IOException {
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            int keyIndex = headers.indexOf(keyColumn);
            int sequenceIndex = headers.indexOf(sequenceColumn);
            if (keyIndex < 0 || sequenceIndex < 0) return false;
            Double previousKey = null;
            long previousSequence = Long.MIN_VALUE;
            for (CSVRecord record : parser) {
                cancellationCheck.run();
                if (keyIndex >= record.size() || sequenceIndex >= record.size()) return false;
                double key = SortValueSupport.parseFiniteNumber(record.get(keyIndex));
                long sequence = Long.parseLong(record.get(sequenceIndex));
                if (previousKey != null && Double.compare(previousKey, key) == 0
                    && sequence < previousSequence) return false;
                previousKey = key;
                previousSequence = sequence;
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
