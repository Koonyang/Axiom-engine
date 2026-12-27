package com.axiom;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.PushbackInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** Byte-offset index for bounded-memory, random-access CSV page reads. */
final class CsvPageIndexSupport {
    private CsvPageIndexSupport() {}

    static final int PAGE_INDEX_STRIDE = 256;
    private static final int MAX_PAGE_INDEXES = 32;
    private static final ConcurrentHashMap<String, CsvPageIndex> PAGE_INDEXES = new ConcurrentHashMap<>();

    record CsvPageIndex(long fileSize, long modifiedNanos, List<Long> checkpoints, long rowCount) {}
    record CsvPageIndexLookup(CsvPageIndex index, boolean cacheHit, long buildNanos) {}
    private record CsvRecordBoundary(long start, long end, boolean empty) {}

    static CsvPageIndexLookup getCsvPageIndex(Path file, Runnable cancellationCheck) throws IOException {
        Path canonical = file.toRealPath();
        long size = Files.size(canonical);
        long modified = Files.getLastModifiedTime(canonical).to(TimeUnit.NANOSECONDS);
        String key = canonical.toString();
        CsvPageIndex cached = PAGE_INDEXES.get(key);
        if (cached != null && cached.fileSize() == size && cached.modifiedNanos() == modified)
            return new CsvPageIndexLookup(cached, true, 0L);

        long buildStarted = System.nanoTime();
        List<Long> checkpoints = new ArrayList<>();
        long rowCount = 0;
        try (PushbackInputStream input = new PushbackInputStream(
                new BufferedInputStream(Files.newInputStream(canonical), 64 * 1024), 1)) {
            CsvRecordBoundary header = nextCsvRecord(input, 0L);
            long position = header == null ? size : header.end();
            while (position < size) {
                cancellationCheck.run();
                CsvRecordBoundary record = nextCsvRecord(input, position);
                if (record == null || record.end() <= position) break;
                if (!record.empty()) {
                    if (rowCount % PAGE_INDEX_STRIDE == 0) checkpoints.add(record.start());
                    rowCount++;
                }
                position = record.end();
            }
        }
        CsvPageIndex built = new CsvPageIndex(size, modified, List.copyOf(checkpoints), rowCount);
        if (PAGE_INDEXES.size() >= MAX_PAGE_INDEXES && !PAGE_INDEXES.containsKey(key) && !PAGE_INDEXES.isEmpty())
            PAGE_INDEXES.remove(PAGE_INDEXES.keySet().iterator().next());
        PAGE_INDEXES.put(key, built);
        return new CsvPageIndexLookup(built, false, System.nanoTime() - buildStarted);
    }

    private static CsvRecordBoundary nextCsvRecord(PushbackInputStream input, long start) throws IOException {
        long position = start;
        boolean inQuotes = false;
        boolean atFieldStart = true;
        boolean hasContent = false;
        boolean consumed = false;
        while (true) {
            int value = input.read();
            if (value < 0)
                return consumed ? new CsvRecordBoundary(start, position, !hasContent) : null;
            position++;
            consumed = true;
            if (inQuotes) {
                if (value == '"') {
                    int next = input.read();
                    if (next == '"') {
                        position++;
                        hasContent = true;
                        continue;
                    }
                    inQuotes = false;
                    if (next >= 0) input.unread(next);
                } else {
                    hasContent = true;
                }
                continue;
            }
            if (value == '"' && atFieldStart) {
                inQuotes = true;
                atFieldStart = false;
                hasContent = true;
            } else if (value == ',') {
                atFieldStart = true;
                hasContent = true;
            } else if (value == '\n' || value == '\r') {
                if (value == '\r') {
                    int next = input.read();
                    if (next == '\n') position++;
                    else if (next >= 0) input.unread(next);
                }
                return new CsvRecordBoundary(start, position, !hasContent);
            } else {
                atFieldStart = false;
                hasContent = true;
            }
        }
    }
}
