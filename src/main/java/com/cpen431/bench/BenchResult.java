package com.cpen431.bench;

import java.util.Arrays;

/**
 * Immutable result for a single benchmark run (one thread model × one concurrency level).
 */
public class BenchResult {
    public final int concurrency;
    public final String model;          // "NATIVE" or "VIRTUAL"
    public final long[] latenciesNs;    // one entry per completed op
    public final int errorCount;
    public final long wallTimeNs;       // total wall-clock duration of the run

    public BenchResult(int concurrency, String model, long[] latenciesNs, int errorCount, long wallTimeNs) {
        this.concurrency  = concurrency;
        this.model        = model;
        this.latenciesNs  = latenciesNs;
        this.errorCount   = errorCount;
        this.wallTimeNs   = wallTimeNs;
    }

    public double throughput() {
        if (wallTimeNs == 0) return 0;
        return latenciesNs.length / (wallTimeNs / 1e9);
    }

    public double meanMs() {
        if (latenciesNs.length == 0) return 0;
        long sum = 0;
        for (long l : latenciesNs) sum += l;
        return (sum / (double) latenciesNs.length) / 1e6;
    }

    /** p-th percentile latency in ms (0–100). */
    public double percentileMs(double p) {
        if (latenciesNs.length == 0) return 0;
        long[] sorted = Arrays.copyOf(latenciesNs, latenciesNs.length);
        Arrays.sort(sorted);
        int idx = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        idx = Math.max(0, Math.min(idx, sorted.length - 1));
        return sorted[idx] / 1e6;
    }
}
