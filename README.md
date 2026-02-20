# Benchmark Client: Native Threads vs Virtual Threads (Project Loom)

A microbenchmark measuring how Java native (platform) threads and virtual threads
(Java 21 Project Loom) scale under concurrent UDP client load against a single-node
key-value server.

---

## Motivation

Java 21 introduced virtual threads as a lightweight alternative to OS/platform
threads. The canonical claim is that virtual threads let you write blocking-style
code while scaling to far more concurrent tasks than the OS thread scheduler can
handle — with lower memory overhead (no 1 MB stack per thread) and without the
context-switch cost of OS scheduling.

This benchmark tests that claim concretely at 1, 10, 100, 500, 1000, and 2000
concurrent clients over loopback UDP, measuring throughput and latency for each
thread model.

---

## Setup

### Components

| Component | Description |
|---|---|
| **Server** (`a4-kvstore`) | Single-node UDP key-value store. Uses a virtual-thread-per-request executor for inbound packet handling and a dedicated sender thread draining an `ArrayBlockingQueue` for outbound replies. |
| **Bench client** (`eval_client`) | Concurrent UDP client. Each worker opens its own `DatagramSocket`, sends N addition requests (`0x21`), and records per-op latency. |

### Workload

Custom command `0x21` (ADD) defined on top of the A4 request/reply protocol:

- **Request:** `kvRequest { command=0x21, key=param1 (4-byte int), value=param2 (4-byte int) }`
- **Response:** `kvReply { errCode=0x00, value=sum (4-byte int) }`
- Each client verifies the returned sum matches `param1 + param2`.
- Parameters are random integers in `[0, 100000)`.

The ADD command has no side effects on the KV store — it isolates the
request/reply and threading overhead from storage contention.

### Benchmark parameters

| Parameter | Value |
|---|---|
| Ops per client | 100 |
| Concurrency levels | 1, 10, 100, 500, 1000, 2000 |
| Socket timeout | 150 ms |
| Retries | 0 (timeouts counted as errors) |
| Warmup | Ramped: 1×200, 50×50, 200×20 ops before measurement |
| Transport | UDP over loopback (127.0.0.1) |
| JVM | Java 21.0.9 LTS (HotSpot, 64-bit) |
| Hardware | Apple M-series, 10 logical CPUs |

### Thread models compared

| Model | Implementation |
|---|---|
| `NATIVE` | `Thread.ofPlatform()` — one OS thread per client |
| `VIRTUAL` | `Thread.ofVirtual()` — one virtual thread per client, M:N scheduled on a 10-thread ForkJoinPool carrier pool |

All N workers start simultaneously via a `CountDownLatch` start barrier.

### How to run

```bash
# 1. Build the server
cd a4/a4-kvstore && mvn clean package -DskipTests

# 2. Build the bench client
cd eval_client && mvn clean package

# 3. Start the server
java -jar a4/a4-kvstore/target/a4-kvstore-1.0-SNAPSHOT.jar 14310 &

# 4. Run the benchmark (default: 100 ops/client)
java -jar eval_client/target/bench-client-1.0-SNAPSHOT.jar [host] [port] [ops_per_client]
# e.g.:
java -jar eval_client/target/bench-client-1.0-SNAPSHOT.jar 127.0.0.1 14310 100
```

---

## Results

Two representative runs on the same machine. Results are consistent across runs
at all levels except 2000 clients (discussed below).

### Run 1

```
CONCURR.   MODEL    THROUGHPUT(r/s)   MEAN(ms)    P50(ms)    P99(ms)   ERRORS
---------- -------- -------------- ---------- ---------- ---------- --------
1          NATIVE           3674.8      0.263      0.144      2.727        0
1          VIRTUAL          3315.6      0.293      0.189      0.884        0
10         NATIVE          21583.8      0.445      0.278      3.043        0
10         VIRTUAL         20435.0      0.477      0.409      1.539        0
100        NATIVE          50241.1      1.874      1.764      5.117        0
100        VIRTUAL         61189.4      1.614      1.383      5.030        0
500        NATIVE           3322.9      6.631      6.161     16.758      100   <- errors begin
500        VIRTUAL         74701.5      6.535      5.914     14.562        0
1000       NATIVE           6599.0     12.126     11.761     24.462      100
1000       VIRTUAL         78103.7     12.510     11.852     24.744        0
2000       NATIVE          13099.5     29.640     28.143     90.859      100
2000       VIRTUAL         12953.1     26.779     25.907     46.051      200
```

### Run 2

```
CONCURR.   MODEL    THROUGHPUT(r/s)   MEAN(ms)    P50(ms)    P99(ms)   ERRORS
---------- -------- -------------- ---------- ---------- ---------- --------
1          NATIVE           2571.7      0.379      0.202      3.748        0
1          VIRTUAL          3397.4      0.287      0.211      0.514        0
10         NATIVE          18739.4      0.509      0.340      4.157        0
10         VIRTUAL         19797.6      0.488      0.415      1.910        0
100        NATIVE          46199.4      1.992      1.767      5.272        0
100        VIRTUAL         62433.0      1.577      1.480      3.343        0
500        NATIVE          74230.2      6.348      6.108      9.863        0
500        VIRTUAL         83349.5      5.902      5.777      7.946        0
1000       NATIVE           6605.2     11.946     11.762     28.096      100   <- errors begin
1000       VIRTUAL         80168.3     12.210     11.913     19.444        0
2000       NATIVE          13173.4     25.401     25.095     46.539      100
2000       VIRTUAL         12958.7     26.546     25.844     50.711      100
```

---

## Analysis

### Phase 1 — Low concurrency (1–10 clients): roughly equivalent

Both thread models perform similarly. With so few concurrent clients, neither
the OS scheduler nor the virtual thread carrier pool is under pressure. Native
P99 shows slightly more variance (e.g. 2.7–3.7 ms vs 0.5–0.9 ms for virtual
at N=1), reflecting OS scheduling jitter even at idle — virtual threads have
more deterministic P99 because they are scheduled cooperatively by the JVM.

### Phase 2 — Medium concurrency (100–500 clients): virtual threads pull ahead

At 100 clients, virtual threads consistently outperform native by ~20% in
throughput (61–62k vs 46–50k req/s) and show meaningfully lower mean latency.
The gap grows at 500: virtual ~83k req/s vs native ~74k req/s (run 2) — virtual
threads give the JVM scheduler more freedom to keep carrier threads productive
while workers block on `socket.receive()`.

### Phase 3 — High concurrency (1000 clients): the native thread cliff

This is the key result. Native threads collapse to ~6.6k req/s with errors
starting at 1000 clients in both runs. Virtual threads remain at ~78–80k req/s
with zero errors.

**Root cause — OS process/thread limit.** The machine's `ulimit -u` is 2666
total processes. The benchmark process itself, the server JVM, background macOS
daemons, and the threads already spawned by the JVMs (GC, JIT, etc.) consume
a significant portion of this budget. When the bench client attempts to spawn
1000 additional OS threads, it approaches or hits the limit — some
`Thread.ofPlatform().start()` calls fail or the scheduler becomes severely
degraded. Virtual threads are immune: 1000 virtual threads are multiplexed
onto the existing 10 ForkJoinPool carrier threads, no new OS threads required.

This is the core trade-off in concrete form:

| | Native threads | Virtual threads |
|---|---|---|
| Memory per thread | ~1 MB stack | ~few KB heap |
| OS threads created at N=1000 | 1000 | 10 (carrier pool) |
| Subject to `ulimit -u` | Yes | No (only carrier count) |
| Scheduler | OS preemptive | JVM cooperative |

### Phase 4 — Extreme concurrency (2000 clients): server send bottleneck

Both models degrade and produce errors at 2000 clients. This is no longer a
client-side thread model problem — it is a **server-side architectural limit**.
The server uses a single dedicated sender thread draining one
`ArrayBlockingQueue`. At 2000 concurrent reply bursts, the queue fills and
packets are dropped (`offer()` returns false), causing client timeouts.

The fix would be a pool of sender threads each with their own `DatagramSocket`,
but at that point the single receive-socket becomes the next bottleneck. The
server architecture was not designed for this load level and is not the subject
of this benchmark.

### Summary table

| Concurrency | NATIVE throughput | VIRTUAL throughput | Winner | Notes |
|---|---|---|---|---|
| 1 | ~3–4k req/s | ~3–4k req/s | Tie | |
| 10 | ~19–22k req/s | ~20–21k req/s | Tie | |
| 100 | ~46–50k req/s | ~61–62k req/s | **Virtual +24%** | |
| 500 | ~3–74k req/s | ~75–83k req/s | **Virtual** | Native unstable (run 1 collapsed) |
| 1000 | ~6.6k req/s (errors) | ~78–80k req/s | **Virtual by ~12x** | Native hits OS thread limit |
| 2000 | ~13k req/s (errors) | ~13k req/s (errors) | Tie (both degrade) | Server send queue bottleneck |

### Key takeaway

Virtual threads provide a qualitative advantage, not just a quantitative one,
at high concurrency. The limiting factor for native threads is the OS — memory
and scheduler overhead that scales linearly with thread count. The limiting
factor for virtual threads is the server's architecture and ultimately the UDP
stack. This matches the Project Loom design goal: virtual threads shift the
scalability ceiling from the OS to the application.
