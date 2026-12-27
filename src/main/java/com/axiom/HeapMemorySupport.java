package com.axiom;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;

/** JVM heap measurements and conservative in-memory sort budget calculations. */
final class HeapMemorySupport {
    private HeapMemorySupport() { }

    static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    static long heapPoolPeakSum() {
        long peak = 0;
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == MemoryType.HEAP && pool.getPeakUsage() != null) {
                peak += Math.max(0L, pool.getPeakUsage().getUsed());
            }
        }
        return peak;
    }

    static long inMemorySortBudgetBytes() {
        Runtime runtime = Runtime.getRuntime();
        return calculateInMemorySortBudgetBytes(runtime.maxMemory(), usedHeap());
    }

    static long calculateInMemorySortBudgetBytes(long maxHeap, long usedHeapBytes) {
        if (maxHeap <= 0 || usedHeapBytes < 0) return 0;
        long available = Math.max(0L, maxHeap - Math.min(maxHeap, usedHeapBytes));
        long reserve = Math.max(32L * 1024 * 1024, maxHeap / 3);
        long safeAvailable = Math.max(0L, available - reserve);
        return Math.min(maxHeap / 4, safeAvailable);
    }
}
