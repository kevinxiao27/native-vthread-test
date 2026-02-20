package com.cpen431.bench;

import java.net.InetAddress;

/**
 * Entry point.
 *
 * Usage:
 *   java -jar bench-client.jar [host] [port] [ops_per_client]
 *
 * Defaults:
 *   host           = 127.0.0.1
 *   port           = 14310
 *   ops_per_client = 500
 *
 * Concurrency sweep: 1, 10, 100, 500, 1000, 2000
 *
 * Each concurrency level is tested with both native threads and virtual threads.
 * Results are printed as a formatted table and CSV to stdout.
 */
public class BenchClient {

    private static final int[] CONCURRENCY_LEVELS = {1, 10, 100, 500, 1000, 2000};

    public static void main(String[] args) throws Exception {
        String host          = args.length > 0 ? args[0] : "127.0.0.1";
        int    port          = args.length > 1 ? Integer.parseInt(args[1]) : 14310;
        int    opsPerClient  = args.length > 2 ? Integer.parseInt(args[2]) : 100;

        InetAddress addr = InetAddress.getByName(host);

        System.out.printf("Benchmark config:%n");
        System.out.printf("  server         : %s:%d%n", host, port);
        System.out.printf("  ops/client     : %d%n", opsPerClient);
        System.out.printf("  concurrency    : 1, 10, 100, 500, 1000, 2000%n");
        System.out.printf("  workload       : ADD (0x21) — param1 + param2, verify result%n");
        System.out.printf("  thread models  : native platform threads vs virtual threads (Loom)%n");
        System.out.printf("%n");

        // Warm up: ramp up concurrency to prime the server's send queue and JIT
        System.err.println("Warming up server...");
        warmUp(addr, port, 1,   200);
        warmUp(addr, port, 50,  50);
        warmUp(addr, port, 200, 20);
        Thread.sleep(300);
        System.err.println("Warmup done.\n");

        BenchRunner runner = new BenchRunner(addr, port, opsPerClient, CONCURRENCY_LEVELS);
        runner.run();
    }

    private static void warmUp(InetAddress addr, int port, int concurrency, int ops) throws Exception {
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(1);
        Thread[] threads = new Thread[concurrency];
        ClientWorker[] workers = new ClientWorker[concurrency];
        for (int i = 0; i < concurrency; i++) {
            workers[i] = new ClientWorker(addr, port, ops, latch);
            threads[i] = Thread.ofPlatform().unstarted(workers[i]);
            threads[i].start();
        }
        latch.countDown();
        int errors = 0;
        for (int i = 0; i < concurrency; i++) {
            threads[i].join();
            errors += workers[i].errorCount;
        }
        if (errors > 0) {
            System.err.printf("WARNING: %d warm-up errors — is the server running?%n", errors);
        }
    }
}
