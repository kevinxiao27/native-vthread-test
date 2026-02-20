package com.cpen431.bench;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Entry point.
 *
 * Usage:
 *   java -jar bench-client.jar [host] [port] [ops_per_client]
 *
 * Defaults:
 *   host           = 127.0.0.1
 *   port           = 14310
 *   ops_per_client = 100
 *
 * Concurrency sweep: 1, 10, 100, 500, 1000, 2000
 *
 * Each concurrency level is tested with:
 *   NATIVE  — fixed platform-thread pool (N OS threads)
 *   VIRTUAL — virtual-thread-per-task executor (~10 carrier OS threads)
 */
public class BenchClient {

    private static final int[] CONCURRENCY_LEVELS = {1, 10, 100, 500, 1000, 2000};

    public static void main(String[] args) throws Exception {
        String host         = args.length > 0 ? args[0] : "127.0.0.1";
        int    port         = args.length > 1 ? Integer.parseInt(args[1]) : 14310;
        int    opsPerClient = args.length > 2 ? Integer.parseInt(args[2]) : 100;

        InetSocketAddress serverAddr = new InetSocketAddress(InetAddress.getByName(host), port);

        System.out.printf("Benchmark config:%n");
        System.out.printf("  server         : %s:%d%n", host, port);
        System.out.printf("  ops/client     : %d%n", opsPerClient);
        System.out.printf("  concurrency    : 1, 10, 100, 500, 1000, 2000%n");
        System.out.printf("  workload       : ADD (0x21) — param1 + param2, verify result%n");
        System.out.printf("  thread models  : NATIVE (fixed pool) vs VIRTUAL (Loom)%n");
        System.out.printf("  carrier threads: %d (ForkJoinPool parallelism)%n",
                Runtime.getRuntime().availableProcessors());
        System.out.printf("%n");

        // Ramped warmup — prime JIT, server send queue, and OS socket buffers
        System.err.println("Warming up...");
        warmUp(serverAddr, 1,   200);
        warmUp(serverAddr, 50,  50);
        warmUp(serverAddr, 200, 20);
        Thread.sleep(300);
        System.err.println("Warmup done.\n");

        BenchRunner runner = new BenchRunner(serverAddr, opsPerClient, CONCURRENCY_LEVELS);
        runner.run();
    }

    // -----------------------------------------------------------------------

    private static void warmUp(InetSocketAddress addr, int concurrency, int ops) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        List<ClientWorker> workers = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            workers.add(new ClientWorker(addr, ops, latch));
        }

        // Always use platform threads for warmup — just need the server warm
        ExecutorService ex = Executors.newFixedThreadPool(concurrency);
        List<Future<ClientWorker.Result>> futures = new ArrayList<>(concurrency);
        for (ClientWorker w : workers) futures.add(ex.submit(w));

        latch.countDown();
        int errors = 0;
        for (Future<ClientWorker.Result> f : futures) errors += f.get().errorCount();
        ex.shutdown();

        if (errors > 0) {
            System.err.printf("  WARNING: %d warmup errors — is the server running?%n", errors);
        }
    }
}
