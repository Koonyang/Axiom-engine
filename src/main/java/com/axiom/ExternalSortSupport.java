package com.axiom;

import java.io.IOException;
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
    /** Most run files that may be open at the same time during one merge. */
    static final int MAX_MERGE_FAN_IN = 64;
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
                      long intermediateMergeMs, long finalMergeMs) { }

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
     * Merges sorted runs into target. Runs are merged in groups of at most fanIn consecutive runs
     * until at most fanIn remain, then merged into target. Ties go to the earlier run, so the sort
     * is stable. Consumed runs and intermediates are deleted; on failure the intermediates are
     * deleted and the input runs that were not yet consumed are left for the caller.
     */
    static MergeStats merge(List<Path> runs, Path target, Path workDir, int fanIn,
                            Comparator<String[]> comparator, RunIo io, Runnable cancelCheck) throws IOException {
        if (fanIn < 2) throw new IllegalArgumentException("fanIn must be at least 2");
        List<Path> current = new ArrayList<>(runs);
        List<Path> intermediates = new ArrayList<>();
        int passes = 0;
        long intermediateStarted = System.nanoTime();
        try {
            while (current.size() > fanIn) {
                List<Path> next = new ArrayList<>();
                for (int from = 0; from < current.size(); from += fanIn) {
                    List<Path> group = current.subList(from, Math.min(current.size(), from + fanIn));
                    if (group.size() == 1) { next.add(group.get(0)); continue; }
                    Path merged = Files.createTempFile(workDir, "merge-", ".tmp");
                    intermediates.add(merged);
                    mergeGroup(group, merged, comparator, io, cancelCheck);
                    for (Path consumed : group) deleteQuietly(consumed);
                    next.add(merged);
                }
                current = next;
                passes++;
            }
            long finalStarted = System.nanoTime();
            long intermediateMs = (finalStarted - intermediateStarted) / 1_000_000L;
            long rows = mergeGroup(current, target, comparator, io, cancelCheck);
            for (Path consumed : current) deleteQuietly(consumed);
            return new MergeStats(passes, intermediates.size(), rows, intermediateMs,
                (System.nanoTime() - finalStarted) / 1_000_000L);
        } catch (IOException | RuntimeException e) {
            for (Path intermediate : intermediates) deleteQuietly(intermediate);
            throw e;
        }
    }

    private static long mergeGroup(List<Path> group, Path target, Comparator<String[]> comparator,
                                   RunIo io, Runnable cancelCheck) throws IOException {
        List<RowSource> sources = new ArrayList<>();
        long rows = 0;
        try {
            PriorityQueue<int[]> queue = new PriorityQueue<>(Math.max(1, group.size()), (l, r) -> {
                int compared = comparator.compare(sources.get(l[0]).current(), sources.get(r[0]).current());
                return compared != 0 ? compared : Integer.compare(l[0], r[0]);
            });
            for (int i = 0; i < group.size(); i++) {
                RowSource source = io.open(group.get(i));
                sources.add(source);
                if (source.current() != null) queue.add(new int[] {i});
            }
            try (RowSink sink = io.create(target)) {
                while (!queue.isEmpty()) {
                    cancelCheck.run();
                    int[] top = queue.poll();
                    RowSource source = sources.get(top[0]);
                    sink.write(source.current());
                    rows++;
                    source.advance();
                    if (source.current() != null) queue.add(top);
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
