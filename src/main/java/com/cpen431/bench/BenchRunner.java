package com.cpen431.bench;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Orchestrates the full benchmark sweep.
 *
 * For each concurrency level N, two runs are performed:
 *
 *   NATIVE  — Executors.newFixedThreadPool(N)
 *             Each task runs on a dedicated OS (platform) thread.
 *             Total OS threads created = N.  This is the classic model.
 *
 *   VIRTUAL — Executors.newVirtualThreadPerTaskExecutor()
 *             Each task runs on a virtual thread, M:N scheduled onto a
 *             ForkJoinPool of ~CPU-count carrier OS threads.
 *             Total OS threads created = ~10 (carrier pool), regardless of N.
 *
 * Both executors receive the exact same set of ClientWorker Callable tasks and
 * the same CountDownLatch start barrier — the only variable is the executor.
 *
 * This avoids the previous architecture's problem of spawning N raw OS threads
 * via Thread.ofPlatform(), which hit macOS ulimit -u at high N and masked the
 * real throughput/latency differences.
 */
public class BenchRunner {

    private final InetSocketAddress serverAddr;
    private final int               opsPerClient;
    private final int[]             concurrencyLevels;

    public BenchRunner(InetSocketAddress serverAddr,
                       int opsPerClient, int[] concurrencyLevels) {
        this.serverAddr        = serverAddr;
        this.opsPerClient      = opsPerClient;
        this.concurrencyLevels = concurrencyLevels;
    }

    public List<BenchResult> run() throws Exception {
        List<BenchResult> results = new ArrayList<>();

        printHeader();

        for (int n : concurrencyLevels) {
            BenchResult native_  = runLevel(n, false);
            BenchResult virtual_ = runLevel(n, true);
            results.add(native_);
            results.add(virtual_);
            printRow(native_);
            printRow(virtual_);

            // Let the server's send queue and OS socket buffers drain between levels
            Thread.sleep(500);
        }

        printCsvFooter(results);
        return results;
    }

    // -----------------------------------------------------------------------

    private BenchResult runLevel(int n, boolean useVirtual) throws Exception {
        String model = useVirtual ? "VIRTUAL" : "NATIVE ";
        System.err.printf("  Running %-8s concurrency=%-5d ...", model, n);

        CountDownLatch startGun = new CountDownLatch(1);

        // Build all tasks before creating the executor so setup cost isn't measured
        List<ClientWorker> workers = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            workers.add(new ClientWorker(serverAddr, opsPerClient, startGun));
        }

        ExecutorService executor = useVirtual
                ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(n);

        List<Future<ClientWorker.Result>> futures = new ArrayList<>(n);
        for (ClientWorker w : workers) {
            futures.add(executor.submit(w));
        }

        long wallStart = System.nanoTime();
        startGun.countDown();   // all tasks fire simultaneously

        // Collect results
        long[] allLats = new long[n * opsPerClient];
        int    errors  = 0;
        int    idx     = 0;

        for (Future<ClientWorker.Result> f : futures) {
            ClientWorker.Result r = f.get(); // blocks until that task completes
            System.arraycopy(r.latenciesNs(), 0, allLats, idx, r.latenciesNs().length);
            idx    += r.latenciesNs().length;
            errors += r.errorCount();
        }

        long wallEnd = System.nanoTime();

        executor.shutdown();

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
