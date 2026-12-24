package com.axiom;

import com.univocity.parsers.csv.CsvParser;
import com.univocity.parsers.csv.CsvParserSettings;
import java.io.FilterReader;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

/** Shared CSV input reader used by grouped scans and grouped pipelines. */
final class CsvReadSupport {
    private CsvReadSupport() {}

    private static final class ProfiledReader extends FilterReader {
        private long readNanos;
        ProfiledReader(Reader reader) { super(reader); }
        @Override public int read(char[] buffer, int offset, int length) throws IOException {
            long started = System.nanoTime();
            try { return super.read(buffer, offset, length); }
            finally { readNanos += System.nanoTime() - started; }
        }
        @Override public int read() throws IOException {
            long started = System.nanoTime();
            try { return super.read(); }
            finally { readNanos += System.nanoTime() - started; }
        }
        long readNanos() { return readNanos; }
    }

    static final class ProfiledCsvReader implements AutoCloseable {
        private final Reader reader;
        private final ProfiledReader profiledReader;
        private final CsvParser parser;
        private final List<String> headers;

        ProfiledCsvReader(Path file, boolean includeProfile) throws IOException {
            Reader source = Files.newBufferedReader(file, StandardCharsets.UTF_8);
            this.profiledReader = includeProfile ? new ProfiledReader(source) : null;
            this.reader = includeProfile ? profiledReader : source;
            CsvParserSettings settings = new CsvParserSettings();
            settings.setHeaderExtractionEnabled(true);
            settings.setLineSeparatorDetectionEnabled(true);
            settings.setSkipEmptyLines(true);
            settings.setCommentProcessingEnabled(false);
            settings.setIgnoreLeadingWhitespaces(false);
            settings.setIgnoreTrailingWhitespaces(false);
            settings.setMaxCharsPerColumn(-1);
            settings.setNormalizeLineEndingsWithinQuotes(false);
            settings.setReadInputOnSeparateThread(false);
            settings.setInputBufferSize(64 * 1024);
            this.parser = new CsvParser(settings);
            this.parser.beginParsing(reader);
            String[] parsedHeaders = parser.getContext().headers();
            this.headers = parsedHeaders == null ? List.of() : Arrays.asList(parsedHeaders);
        }

        List<String> headers() { return headers; }
        long readNanos() { return profiledReader == null ? 0L : profiledReader.readNanos(); }
        String[] nextRecord() {
            String[] record = parser.parseNext();
            if (record != null) {
                for (int i = 0; i < record.length; i++) {
                    if (record[i] == null) record[i] = "";
                }
            }
            return record;
        }

        @Override
        public void close() throws IOException {
            try { parser.stopParsing(); }
            finally { reader.close(); }
        }
    }
}
