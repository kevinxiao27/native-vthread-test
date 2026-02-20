package com.cpen431.bench;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Orchestrates the full benchmark sweep.
 *
 * For each concurrency level, it runs:
 *   1. Native platform threads  (Thread.ofPlatform())
 *   2. Virtual threads          (Thread.ofVirtual())
 *
 * Each run: all N client workers start simultaneously via CountDownLatch,
 * each sends OPS_PER_CLIENT addition requests, results are aggregated.
 */
public class BenchRunner {

    private final InetAddress serverAddr;
    private final int         serverPort;
    private final int         opsPerClient;
    private final int[]       concurrencyLevels;

    public BenchRunner(InetAddress serverAddr, int serverPort,
                       int opsPerClient, int[] concurrencyLevels) {
        this.serverAddr        = serverAddr;
        this.serverPort        = serverPort;
        this.opsPerClient      = opsPerClient;
        this.concurrencyLevels = concurrencyLevels;
    }

    public List<BenchResult> run() throws InterruptedException {
        List<BenchResult> results = new ArrayList<>();

        printHeader();

        for (int n : concurrencyLevels) {
            BenchResult native_  = runLevel(n, false);
            BenchResult virtual_ = runLevel(n, true);
            results.add(native_);
            results.add(virtual_);
            printRow(native_);
            printRow(virtual_);

            // Small pause between levels so the server drains its cache
            Thread.sleep(500);
        }

        printCsvFooter(results);
        return results;
    }

    // -----------------------------------------------------------------------

    private BenchResult runLevel(int n, boolean useVirtual) throws InterruptedException {
        String model = useVirtual ? "VIRTUAL" : "NATIVE ";
        System.err.printf("  Running %-8s concurrency=%-5d ...", model, n);

        ClientWorker[] workers = new ClientWorker[n];
        CountDownLatch startGun = new CountDownLatch(1);

        for (int i = 0; i < n; i++) {
            workers[i] = new ClientWorker(serverAddr, serverPort, opsPerClient, startGun);
        }

        Thread[] threads = new Thread[n];
        Thread.Builder builder = useVirtual
                ? Thread.ofVirtual()
                : Thread.ofPlatform();

        for (int i = 0; i < n; i++) {
            threads[i] = builder.unstarted(workers[i]);
        }

        for (Thread t : threads) t.start();

        long wallStart = System.nanoTime();
        startGun.countDown(); // release all threads simultaneously

        for (Thread t : threads) t.join();
        long wallEnd = System.nanoTime();

        // Aggregate
        int totalOps    = n * opsPerClient;
        long[] allLats  = new long[totalOps];
        int errors      = 0;
        int idx         = 0;
        for (ClientWorker w : workers) {
            if (w.latenciesNs != null) {
                System.arraycopy(w.latenciesNs, 0, allLats, idx, w.latenciesNs.length);
                idx += w.latenciesNs.length;
            }
            errors += w.errorCount;
        }

        BenchResult result = new BenchResult(n, model.trim(), allLats, errors, wallEnd - wallStart);
        System.err.printf(" done (%.1f req/s, %d errors)\n", result.throughput(), errors);
        return result;
    }

    // -----------------------------------------------------------------------
    // Output formatting

    private static final String HDR_FMT = "%-10s %-8s %14s %10s %10s %10s %8s%n";
    private static final String ROW_FMT = "%-10d %-8s %14.1f %10.3f %10.3f %10.3f %8d%n";

    private void printHeader() {
        System.out.printf("%n");
        System.out.printf(HDR_FMT,
                "CONCURR.", "MODEL", "THROUGHPUT(r/s)", "MEAN(ms)", "P50(ms)", "P99(ms)", "ERRORS");
        System.out.printf(HDR_FMT,
                "----------", "--------",
                "--------------", "----------", "----------", "----------", "--------");
    }

    private void printRow(BenchResult r) {
        System.out.printf(ROW_FMT,
                r.concurrency, r.model,
                r.throughput(), r.meanMs(),
                r.percentileMs(50), r.percentileMs(99),
                r.errorCount);
    }

    private void printCsvFooter(List<BenchResult> results) {
        System.out.println("\n--- CSV ---");
        System.out.println("concurrency,model,throughput_rps,mean_ms,p50_ms,p99_ms,errors");
        for (BenchResult r : results) {
            System.out.printf("%d,%s,%.2f,%.4f,%.4f,%.4f,%d%n",
                    r.concurrency, r.model,
                    r.throughput(), r.meanMs(),
                    r.percentileMs(50), r.percentileMs(99),
                    r.errorCount);
        }
    }
}
