package com.axiom;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

/**
 * JDK-only helpers for the external merge sort: bounded fan-in multi-pass merge and a
 * deterministic memory budget. CSV parsing stays in {@link Main}; rows are String arrays here.
 */
final class ExternalSortSupport {
    /** Hard cap on run files open at once in one merge, whatever memory and descriptors allow. */
    static final int MAX_MERGE_FAN_IN = 256;
    /** Buffers and stream objects held per open run, with a safety factor over the 8KiB read buffer. */
    private static final long CURSOR_FIXED_BYTES = 24L * 1024;
    /** Held by the output side of a merge (write buffer, encoder, printer). */
    private static final long SINK_RESERVE_BYTES = 256L * 1024;
    private static final int RUN_READ_BUFFER_BYTES = 8 * 1024;
    private static final int RUN_WRITE_BUFFER_BYTES = 32 * 1024;
    private static final int MAX_CELL_BYTES = 32 * 1024 * 1024;
    /** Most external sorts that may run at the same time. */
    static final int EXTERNAL_SORT_PERMITS = 2;
    /** How long a request waits for a permit before it is rejected. */
    static final long PERMIT_WAIT_SECONDS = 30;

    private static final long MIN_CHUNK_BUDGET_BYTES = 1024L * 1024;

    private ExternalSortSupport() { }

    interface RowSource extends AutoCloseable {
        /** Current row, or null when the run is exhausted. */
        String[] current();
        void advance() throws IOException;
        @Override void close() throws IOException;
    }

    interface RowSink extends AutoCloseable {
        void write(String[] row) throws IOException;
        @Override void close() throws IOException;
    }

    interface RunIo {
        RowSource open(Path run) throws IOException;
        RowSink create(Path target) throws IOException;
    }

    record MergeStats(int intermediatePasses, int intermediateFiles, long rows,
                      long intermediateMergeMs, long finalMergeMs, int rewrittenRuns, int peakOpenFiles,
                      long comparisons, long numericKeyExtractions) { }

    /** Conservative heap held by one row while it is the current row of a merge cursor. */
    static long estimateMergeRowBytes(String[] row) {
        long estimate = 64L + 64L * row.length;
        for (String value : row) estimate += 2L * value.length();
        return estimate;
    }

    /** Per open run: fixed buffers plus the current row and the row being decoded. */
    static long mergeCursorBytes(long maxRowMergeBytes) {
        return CURSOR_FIXED_BYTES + 2L * Math.max(0, maxRowMergeBytes);
    }

    /**
     * Fan-in for one merge: as many runs as the memory share allows (after the output side), but
     * never above the hard cap or a quarter of the descriptor limit split across the permits,
     * and returns 0 when even the minimum two-input merge cannot fit. Depends only on its arguments.
     */
    static int maxFanIn(long memoryShareBytes, long cursorBytes, long maxFileDescriptors, int permits) {
        long memoryLimit = Math.max(0, memoryShareBytes - SINK_RESERVE_BYTES) / Math.max(1, cursorBytes);
        long descriptorLimit = maxFileDescriptors > 0
            ? (maxFileDescriptors / 4) / Math.max(1, permits) - 1
            : MAX_MERGE_FAN_IN;
        long limit = Math.min(MAX_MERGE_FAN_IN, Math.min(memoryLimit, descriptorLimit));
        return limit < 2 ? 0 : (int) limit;
    }

    /** Sink for intermediate runs: one marker byte per row, then length-prefixed UTF-8 cells. */
    static RowSink createBinaryRun(Path file) throws IOException {
        DataOutputStream out = new DataOutputStream(
            new BufferedOutputStream(Files.newOutputStream(file), RUN_WRITE_BUFFER_BYTES));
        return new RowSink() {
            @Override public void write(String[] row) throws IOException {
                out.writeByte(1);
                for (String cell : row) {
                    byte[] bytes = cell.getBytes(StandardCharsets.UTF_8);
                    out.writeInt(bytes.length);
                    out.write(bytes);
                }
            }
            @Override public void close() throws IOException {
                try { out.writeByte(0); } finally { out.close(); }
            }
        };
    }

    /** Reads a run written by {@link #createBinaryRun}; a missing end marker is an error. */
    static RowSource openBinaryRun(Path file, int columns) throws IOException {
        DataInputStream in = new DataInputStream(
            new BufferedInputStream(Files.newInputStream(file), RUN_READ_BUFFER_BYTES));
        RowSource source = new RowSource() {
            private String[] row;
            @Override public String[] current() { return row; }
            @Override public void advance() throws IOException {
                int marker = in.read();
                if (marker == 0) { row = null; return; }
                if (marker != 1) throw new IOException(marker < 0 ? "Truncated sort run" : "Corrupt sort run");
                String[] next = new String[columns];
                for (int i = 0; i < columns; i++) {
                    int length = in.readInt();
                    if (length < 0 || length > MAX_CELL_BYTES) throw new IOException("Corrupt sort run");
                    byte[] bytes = new byte[length];
                    in.readFully(bytes);
                    next[i] = new String(bytes, StandardCharsets.UTF_8);
                }
                row = next;
            }
            @Override public void close() throws IOException { in.close(); }
        };
        try {
            source.advance();
        } catch (IOException | RuntimeException e) {
            try { in.close(); } catch (IOException ignored) { }
            throw e;
        }
        return source;
    }

    /**
     * Heap share reserved for all external sorts together: a fixed fraction of the maximum heap,
     * so it does not move with GC timing.
     */
    static long externalSortPoolBytes(long maxHeapBytes) {
        return Math.max(0, maxHeapBytes / 4);
    }

    /**
     * Chunk budget actually applied: the request, capped at an equal share of the pool for each
     * permit, and never below 1MiB. Depends only on its arguments.
     */
    static long effectiveChunkBudgetBytes(long requestedBytes, long maxHeapBytes, int permits) {
        long share = externalSortPoolBytes(maxHeapBytes) / Math.max(1, permits);
        return Math.max(MIN_CHUNK_BUDGET_BYTES, Math.min(requestedBytes, share));
    }

    /**
     * Merges sorted runs into target with at most fanIn runs open at once. While more than fanIn
     * runs remain, only the leading runs that must be merged are merged (a few groups of up to
     * fanIn consecutive runs, enough to leave exactly fanIn runs); beyond fanIn squared runs every
     * run goes through a full grouping pass first. Ties go to the earlier run, so the sort is
     * stable. Consumed runs and intermediates are deleted; on failure the intermediates are
     * deleted and the input runs that were not yet consumed are left for the caller.
     */
    static MergeStats merge(List<Path> runs, Path target, Path workDir, int fanIn,
                            Comparator<String[]> comparator, RunIo io, Runnable cancelCheck) throws IOException {
        return merge(runs, target, workDir, fanIn, comparator, io, null, cancelCheck);
    }

    /**
     * Numeric-key variant: parse each row's key once when it enters a merge cursor instead of
     * reparsing both values on every priority-queue comparison.
     */
    static MergeStats merge(List<Path> runs, Path target, Path workDir, int fanIn,
                            Comparator<String[]> comparator, RunIo io,
                            java.util.function.ToDoubleFunction<String[]> numericKey,
                            Runnable cancelCheck) throws IOException {
        if (fanIn < 2) throw new IllegalArgumentException("fanIn must be at least 2");
        List<Path> current = new ArrayList<>(runs);
        List<Path> intermediates = new ArrayList<>();
        int[] peakOpen = {0};
        long[] comparisons = {0};
        long[] numericKeyExtractions = {0};
        int passes = 0;
        int rewritten = 0;
        long intermediateStarted = System.nanoTime();
        try {
            while (current.size() > fanIn) {
                int n = current.size();
                List<Integer> groupSizes = new ArrayList<>();
                if ((long) n <= (long) fanIn * fanIn) {
                    int reduce = n - fanIn;
                    int groups = (reduce + fanIn - 2) / (fanIn - 1);
                    for (int g = 0; g < groups - 1; g++) groupSizes.add(fanIn);
                    groupSizes.add(reduce - (groups - 1) * (fanIn - 1) + 1);
                } else {
                    for (int from = 0; from < n; from += fanIn) groupSizes.add(Math.min(fanIn, n - from));
                }
                List<Path> next = new ArrayList<>();
                int from = 0;
                for (int size : groupSizes) {
                    List<Path> group = current.subList(from, from + size);
                    from += size;
                    if (size == 1) { next.add(group.get(0)); continue; }
                    Path merged = Files.createTempFile(workDir, "merge-", ".tmp");
                    intermediates.add(merged);
                    mergeGroup(group, merged, comparator, io, numericKey, cancelCheck, peakOpen, comparisons, numericKeyExtractions);
                    rewritten += size;
                    for (Path consumed : group) deleteQuietly(consumed);
                    next.add(merged);
                }
                next.addAll(current.subList(from, n));
                current = next;
                passes++;
            }
            long finalStarted = System.nanoTime();
            long intermediateMs = (finalStarted - intermediateStarted) / 1_000_000L;
            long rows = mergeGroup(current, target, comparator, io, numericKey, cancelCheck, peakOpen, comparisons, numericKeyExtractions);
            for (Path consumed : current) deleteQuietly(consumed);
            return new MergeStats(passes, intermediates.size(), rows, intermediateMs,
                (System.nanoTime() - finalStarted) / 1_000_000L, rewritten, peakOpen[0],
                comparisons[0], numericKeyExtractions[0]);
        } catch (IOException | RuntimeException e) {
            for (Path intermediate : intermediates) deleteQuietly(intermediate);
            throw e;
        }
    }

    private static long mergeGroup(List<Path> group, Path target, Comparator<String[]> comparator,
                                   RunIo io, java.util.function.ToDoubleFunction<String[]> numericKey,
                                   Runnable cancelCheck, int[] peakOpen, long[] comparisons,
                                   long[] numericKeyExtractions) throws IOException {
        List<RowSource> sources = new ArrayList<>();
        double[] numericKeys = numericKey == null ? null : new double[group.size()];
        long rows = 0;
        try {
            PriorityQueue<int[]> queue = new PriorityQueue<>(Math.max(1, group.size()), (l, r) -> {
                comparisons[0]++;
                int compared = numericKeys == null
                    ? comparator.compare(sources.get(l[0]).current(), sources.get(r[0]).current())
                    : Double.compare(numericKeys[l[0]], numericKeys[r[0]]);
                return compared != 0 ? compared : Integer.compare(l[0], r[0]);
            });
            for (int i = 0; i < group.size(); i++) {
                RowSource source = io.open(group.get(i));
                sources.add(source);
                if (source.current() != null) {
                    if (numericKeys != null) {
                        numericKeys[i] = numericKey.applyAsDouble(source.current());
                        numericKeyExtractions[0]++;
                    }
                    queue.add(new int[] {i});
                }
            }
            try (RowSink sink = io.create(target)) {
                peakOpen[0] = Math.max(peakOpen[0], sources.size() + 1);
                while (!queue.isEmpty()) {
                    cancelCheck.run();
                    int[] top = queue.poll();
                    RowSource source = sources.get(top[0]);
                    sink.write(source.current());
                    rows++;
                    source.advance();
                    if (source.current() != null) {
                        if (numericKeys != null) {
                            numericKeys[top[0]] = numericKey.applyAsDouble(source.current());
                            numericKeyExtractions[0]++;
                        }
                        queue.add(top);
                    }
                }
            }
            return rows;
        } finally {
            for (RowSource source : sources) {
                try { source.close(); } catch (IOException ignored) { }
            }
        }
    }

    private static void deleteQuietly(Path file) {
        try { Files.deleteIfExists(file); } catch (IOException ignored) { }
    }
}
