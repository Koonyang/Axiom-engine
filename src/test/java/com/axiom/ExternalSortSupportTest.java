package com.axiom;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ExternalSortSupportTest {
    private static final Comparator<String[]> BY_KEY =
        Comparator.comparingInt((String[] row) -> Integer.parseInt(row[0]));

    /** Tab-separated run files with a header line; tracks how many sources are open at once. */
    private static final class TsvIo implements ExternalSortSupport.RunIo {
        final AtomicInteger open = new AtomicInteger();
        final AtomicInteger maxOpen = new AtomicInteger();

        @Override public ExternalSortSupport.RowSource open(Path run) throws IOException {
            BufferedReader reader = Files.newBufferedReader(run, StandardCharsets.UTF_8);
            reader.readLine();
            int now = open.incrementAndGet();
            maxOpen.accumulateAndGet(now, Math::max);
            return new ExternalSortSupport.RowSource() {
                String[] current = read();
                private String[] read() throws IOException {
                    String line = reader.readLine();
                    return line == null ? null : line.split("\t", -1);
                }
                @Override public String[] current() { return current; }
                @Override public void advance() throws IOException { current = read(); }
                @Override public void close() throws IOException { open.decrementAndGet(); reader.close(); }
            };
        }

        @Override public ExternalSortSupport.RowSink create(Path target) throws IOException {
            BufferedWriter writer = Files.newBufferedWriter(target, StandardCharsets.UTF_8);
            writer.write("key\tseq\n");
            int now = open.incrementAndGet();
            maxOpen.accumulateAndGet(now, Math::max);
            return new ExternalSortSupport.RowSink() {
                @Override public void write(String[] row) throws IOException {
                    writer.write(String.join("\t", row));
                    writer.write("\n");
                }
                @Override public void close() throws IOException { open.decrementAndGet(); writer.close(); }
            };
        }
    }

    /** Writes sorted runs of random keys; seq encodes (run, position) so source order is checkable. */
    private static List<String[]> writeRuns(Path dir, TsvIo io, int runCount, int rowsPerRun, long seed) throws IOException {
        Random random = new Random(seed);
        List<String[]> all = new ArrayList<>();
        for (int r = 0; r < runCount; r++) {
            List<String[]> rows = new ArrayList<>();
            for (int i = 0; i < rowsPerRun; i++) {
                rows.add(new String[] {String.valueOf(random.nextInt(8)), String.format("%05d-%05d", r, i)});
            }
            rows.sort(BY_KEY);
            Path run = dir.resolve(String.format("run-%05d.tsv", r));
            try (ExternalSortSupport.RowSink sink = io.create(run)) {
                for (String[] row : rows) sink.write(row);
            }
            all.addAll(rows);
        }
        return all;
    }

    private static List<Path> listRuns(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            List<Path> runs = new ArrayList<>(files.filter(p -> p.getFileName().toString().startsWith("run-")).toList());
            runs.sort(Comparator.comparing(p -> p.getFileName().toString()));
            return runs;
        }
    }

    private static long fileCount(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) { return files.count(); }
    }

    private static List<String[]> readRows(Path file) throws IOException {
        List<String[]> rows = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            reader.readLine();
            String line;
            while ((line = reader.readLine()) != null) rows.add(line.split("\t", -1));
        }
        return rows;
    }

    @Test
    void moreRunsThanFanInAreMergedInPassesAndStayStable() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        TsvIo io = new TsvIo();
        List<String[]> all = writeRuns(dir, io, 37, 20, 7L);
        List<Path> runs = listRuns(dir);
        Path target = dir.resolve("final.tsv");

        ExternalSortSupport.MergeStats stats = ExternalSortSupport.merge(runs, target, dir, 4, BY_KEY, io, () -> { });

        List<String[]> expected = new ArrayList<>(all);
        expected.sort(BY_KEY); // List.sort is stable, so ties keep run order
        List<String[]> actual = readRows(target);
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
        assertEquals(expected.size(), stats.rows());
        assertTrue(stats.intermediatePasses() >= 2, "37 runs with fan-in 4 need several intermediate passes");
        assertTrue(stats.intermediateFiles() > 0);
        assertTrue(io.maxOpen.get() <= 4 + 1, "open sources must stay within fan-in plus one sink, was " + io.maxOpen.get());
        assertEquals(0, io.open.get(), "all sources and sinks must be closed");
        assertEquals(1, fileCount(dir), "consumed runs and intermediates must be deleted, only the target remains");
    }

    @Test
    void numericMergeCachesEachCursorKeyAndPreservesStableDescendingOrder() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-numeric-");
        TsvIo io = new TsvIo();
        List<Path> runs = new ArrayList<>();
        List<String[]> expected = new ArrayList<>();
        String[][] values = {
            {"9", "a"}, {"5", "b"}, {"5", "c"}, {"1", "d"},
            {"8", "e"}, {"5", "f"}, {"2", "g"}, {"1", "h"}
        };
        for (int r = 0; r < 2; r++) {
            Path run = dir.resolve(String.format("run-%05d.tsv", r));
            try (ExternalSortSupport.RowSink sink = io.create(run)) {
                for (int i = r * 4; i < (r + 1) * 4; i++) {
                    String[] row = values[i];
                    sink.write(row);
                    expected.add(row);
                }
            }
            runs.add(run);
        }
        expected.sort((left, right) -> Double.compare(
            Double.parseDouble(right[0]), Double.parseDouble(left[0])));
        AtomicInteger keyCalls = new AtomicInteger();

        ExternalSortSupport.MergeStats stats = ExternalSortSupport.merge(
            runs, dir.resolve("final.tsv"), dir, 2,
            (left, right) -> Double.compare(Double.parseDouble(right[0]), Double.parseDouble(left[0])),
            io, row -> {
                keyCalls.incrementAndGet();
                return -Double.parseDouble(row[0]);
            }, () -> { });

        List<String[]> actual = readRows(dir.resolve("final.tsv"));
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
        assertEquals(expected.size(), keyCalls.get(), "each row key should be parsed once in the final merge");
        assertEquals(expected.size(), stats.rows());
        assertEquals(0, io.open.get());
    }

    @Test
    void runsWithinFanInNeedNoIntermediatePass() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        TsvIo io = new TsvIo();
        List<String[]> all = writeRuns(dir, io, 4, 10, 3L);
        Path target = dir.resolve("final.tsv");

        ExternalSortSupport.MergeStats stats =
            ExternalSortSupport.merge(listRuns(dir), target, dir, 4, BY_KEY, io, () -> { });

        assertEquals(0, stats.intermediatePasses());
        assertEquals(0, stats.intermediateFiles());
        assertEquals(all.size(), stats.rows());
    }

    @Test
    void failureDuringMergeRemovesIntermediateFilesAndKeepsInputRuns() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        TsvIo io = new TsvIo();
        writeRuns(dir, io, 20, 10, 11L);
        List<Path> runs = listRuns(dir);
        AtomicInteger checks = new AtomicInteger();
        Runnable cancelAfterSome = () -> {
            if (checks.incrementAndGet() > 150) throw new java.util.concurrent.CancellationException("cancel");
        };

        assertThrows(java.util.concurrent.CancellationException.class,
            () -> ExternalSortSupport.merge(runs, dir.resolve("final.tsv"), dir, 4, BY_KEY, io, cancelAfterSome));

        assertEquals(0, io.open.get(), "handles must be closed after a failure");
        try (Stream<Path> files = Files.list(dir)) {
            assertTrue(files.noneMatch(p -> p.getFileName().toString().startsWith("merge-")),
                "intermediate merge files must be removed on failure");
        }
    }

    @Test
    void fanInBelowTwoIsRejected() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        assertThrows(IllegalArgumentException.class,
            () -> ExternalSortSupport.merge(List.of(), dir.resolve("f.tsv"), dir, 1, BY_KEY, new TsvIo(), () -> { }));
    }

    @Test
    void fanInIsBoundedByMemoryShareHardCapAndFileDescriptors() {
        long mib = 1024L * 1024;
        long cursor = 60L * 1024;
        // 16MiB share / 60KiB per cursor would allow ~270, but the hard cap wins.
        assertEquals(ExternalSortSupport.MAX_MERGE_FAN_IN,
            ExternalSortSupport.maxFanIn(16 * mib, cursor, 1_048_576, 2));
        // Memory limit wins on a small share: (1MiB - reserve) / 60KiB.
        int small = ExternalSortSupport.maxFanIn(mib, cursor, 1_048_576, 2);
        assertTrue(small >= 2 && small < 20, "small share must give a small fan-in, was " + small);
        // File descriptor limit wins: a quarter of 1024 shared by 2 sorts, minus the sink.
        assertEquals(127, ExternalSortSupport.maxFanIn(64 * mib, cursor, 1024, 2));
        // Reject when memory cannot hold the minimum two input cursors and output sink.
        assertEquals(0, ExternalSortSupport.maxFanIn(0, cursor, 1_048_576, 2));
        assertEquals(0, ExternalSortSupport.maxFanIn(16 * mib, cursor, 8, 2),
            "descriptor limits below two input runs plus a sink must reject the merge");
        // Unknown descriptor limit (<= 0) falls back to the hard cap.
        assertEquals(ExternalSortSupport.MAX_MERGE_FAN_IN, ExternalSortSupport.maxFanIn(64 * mib, cursor, -1, 2));
    }

    @Test
    void cursorMemoryEstimateGrowsWithRowWidth() {
        String[] narrow = {"1", "a"};
        String[] wide = new String[256];
        java.util.Arrays.fill(wide, "value");
        assertTrue(ExternalSortSupport.estimateMergeRowBytes(wide) > ExternalSortSupport.estimateMergeRowBytes(narrow));
        assertTrue(ExternalSortSupport.mergeCursorBytes(ExternalSortSupport.estimateMergeRowBytes(wide))
            > ExternalSortSupport.mergeCursorBytes(ExternalSortSupport.estimateMergeRowBytes(narrow)));
    }

    @Test
    void slightlyTooManyRunsRewriteOnlyTheRunsThatMustBeMerged() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        TsvIo io = new TsvIo();
        List<String[]> all = writeRuns(dir, io, 9, 12, 5L);
        Path target = dir.resolve("final.tsv");

        ExternalSortSupport.MergeStats stats =
            ExternalSortSupport.merge(listRuns(dir), target, dir, 8, BY_KEY, io, () -> { });

        assertEquals(1, stats.intermediatePasses());
        assertEquals(1, stats.intermediateFiles());
        assertEquals(2, stats.rewrittenRuns(), "9 runs with fan-in 8 only need two runs merged");
        List<String[]> expected = new ArrayList<>(all);
        expected.sort(BY_KEY);
        List<String[]> actual = readRows(target);
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
        assertEquals(1, fileCount(dir));
    }

    @Test
    void thousandRunsStayWithinFanInAndStayStable() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        TsvIo io = new TsvIo();
        List<String[]> all = writeRuns(dir, io, 1067, 2, 9L);
        Path target = dir.resolve("final.tsv");
        int fanIn = 64;

        ExternalSortSupport.MergeStats stats =
            ExternalSortSupport.merge(listRuns(dir), target, dir, fanIn, BY_KEY, io, () -> { });

        assertTrue(stats.peakOpenFiles() <= fanIn + 1, "peak open files was " + stats.peakOpenFiles());
        assertTrue(io.maxOpen.get() <= fanIn + 1, "observed open handles was " + io.maxOpen.get());
        assertEquals(0, io.open.get());
        List<String[]> expected = new ArrayList<>(all);
        expected.sort(BY_KEY);
        List<String[]> actual = readRows(target);
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) assertArrayEquals(expected.get(i), actual.get(i), "row " + i);
        assertEquals(1, fileCount(dir));
    }

    @Test
    void binaryRunRoundTripKeepsAwkwardValues() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        Path run = dir.resolve("run-00000.run");
        List<String[]> rows = List.of(
            new String[] {"1", "", "a,b", "say \"hi\"", "line1\nline2\r\n", "한글 😀 ñ"},
            new String[] {"2", "x".repeat(100_000), "", "", "", ""},
            new String[] {"3", "\t", " ", "\\", "\u0000", "end"});
        try (ExternalSortSupport.RowSink sink = ExternalSortSupport.createBinaryRun(run)) {
            for (String[] row : rows) sink.write(row);
        }
        List<String[]> read = new ArrayList<>();
        try (ExternalSortSupport.RowSource source = ExternalSortSupport.openBinaryRun(run, 6)) {
            while (source.current() != null) { read.add(source.current()); source.advance(); }
        }
        assertEquals(rows.size(), read.size());
        for (int i = 0; i < rows.size(); i++) assertArrayEquals(rows.get(i), read.get(i), "row " + i);
    }

    @Test
    void emptyBinaryRunHasNoRows() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        Path run = dir.resolve("run-00000.run");
        try (ExternalSortSupport.RowSink sink = ExternalSortSupport.createBinaryRun(run)) { }
        try (ExternalSortSupport.RowSource source = ExternalSortSupport.openBinaryRun(run, 3)) {
            assertTrue(source.current() == null);
        }
    }

    @Test
    void truncatedBinaryRunIsReportedAsAnError() throws Exception {
        Path dir = Files.createTempDirectory("ext-sort-support-");
        Path run = dir.resolve("run-00000.run");
        try (ExternalSortSupport.RowSink sink = ExternalSortSupport.createBinaryRun(run)) {
            sink.write(new String[] {"1", "abcdefghij"});
            sink.write(new String[] {"2", "klmnopqrst"});
        }
        byte[] bytes = Files.readAllBytes(run);
        Files.write(run, java.util.Arrays.copyOf(bytes, bytes.length - 8));
        assertThrows(IOException.class, () -> {
            try (ExternalSortSupport.RowSource source = ExternalSortSupport.openBinaryRun(run, 2)) {
                while (source.current() != null) source.advance();
            }
        });
    }

    @Test
    void effectiveChunkBudgetKeepsDefaultOnSmallHeapAndIsDeterministic() {
        long maxHeap = 129L * 1024 * 1024;
        long eight = 8L * 1024 * 1024;
        assertEquals(eight, ExternalSortSupport.effectiveChunkBudgetBytes(eight, maxHeap, ExternalSortSupport.EXTERNAL_SORT_PERMITS));
        long first = ExternalSortSupport.effectiveChunkBudgetBytes(32L * 1024 * 1024, maxHeap, ExternalSortSupport.EXTERNAL_SORT_PERMITS);
        long second = ExternalSortSupport.effectiveChunkBudgetBytes(32L * 1024 * 1024, maxHeap, ExternalSortSupport.EXTERNAL_SORT_PERMITS);
        assertEquals(first, second, "budget must depend only on its inputs, not on live heap state");
        assertTrue(first < 32L * 1024 * 1024, "a 32MiB request must be clamped on a ~129MB heap");
        assertTrue(first >= eight);
    }

    @Test
    void effectiveChunkBudgetNeverExceedsRequestOrFallsBelowOneMiB() {
        long mib = 1024L * 1024;
        assertEquals(2 * mib, ExternalSortSupport.effectiveChunkBudgetBytes(2 * mib, 4096 * mib, 2));
        assertEquals(mib, ExternalSortSupport.effectiveChunkBudgetBytes(32 * mib, 8 * mib, 2));
        assertEquals(mib, ExternalSortSupport.effectiveChunkBudgetBytes(mib, 1, 2));
    }

    @Test
    void concurrentSortsShareTheExternalPoolWithoutExceedingIt() {
        long maxHeap = 256L * 1024 * 1024;
        int permits = ExternalSortSupport.EXTERNAL_SORT_PERMITS;
        long perSort = ExternalSortSupport.effectiveChunkBudgetBytes(32L * 1024 * 1024, maxHeap, permits);
        assertTrue(perSort * permits <= ExternalSortSupport.externalSortPoolBytes(maxHeap));
    }
}
