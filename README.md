# Benchmark Client: Native Threads vs Virtual Threads (Project Loom)

A microbenchmark measuring how Java native (platform) threads and virtual threads
(Java 21 Project Loom) scale under concurrent UDP client load against a single-node
key-value server.

---

## Motivation

Java 21 introduced virtual threads as a lightweight alternative to OS/platform
threads. The canonical claim is that virtual threads let you write blocking-style
code while scaling to far more concurrent tasks than the OS thread scheduler can
handle — with lower memory overhead and without OS context-switch cost.

This benchmark tests that claim concretely at 1, 10, 100, 500, 1000, and 2000
concurrent clients over loopback UDP, measuring throughput and latency for each
thread model. The workload is a stateless ADD command so the KV store itself is
never a bottleneck — only the threading architecture and the I/O stack matter.

---

## Setup

### Components

| Component | Description |
|---|---|
| **Server** (`a4-kvstore`) | Single-node UDP key-value store. Uses a virtual-thread-per-request executor for inbound dispatch and a 4-sender-thread pool (each with its own `DatagramSocket` and `ArrayBlockingQueue`) for outbound replies. |
| **Bench client** (`eval_client`) | Concurrent UDP client using an `ExecutorService`-based design. Each worker opens its own `DatagramChannel` + `Selector`, sends N ADD requests, records per-op latency. |

### Workload

Custom command `0x21` (ADD) defined on top of the A4 protobuf request/reply protocol:

- **Request:** `kvRequest { command=0x21, key=param1 (4-byte big-endian int), value=param2 (4-byte big-endian int) }`
- **Response:** `kvReply { errCode=0x00, value=sum (4-byte big-endian int) }`
- Each worker verifies the returned sum matches `param1 + param2`.
- Parameters are random integers in `[0, 100000)`.

ADD has no side effects on the KV store — it isolates threading and I/O overhead
from storage contention.

### Thread models compared

| Model | Implementation |
|---|---|
| `NATIVE` | `Executors.newFixedThreadPool(N)` — exactly N OS threads |
| `VIRTUAL` | `Executors.newVirtualThreadPerTaskExecutor()` — N virtual threads on ~10 carrier OS threads |

All N workers start simultaneously via a `CountDownLatch` start barrier.  
Each worker submits `Callable<Result>` tasks; results are collected via `Future.get()`.

### Benchmark parameters

| Parameter | Value |
|---|---|
| Ops per client | 100 |
| Concurrency levels | 1, 10, 100, 500, 1000, 2000 |
| Receive timeout | 200 ms (via `Selector.select(200)`) |
| Retries per op | 2 attempts |
| Warmup | Ramped: 1×200, 50×50, 200×20 ops before measurement |
| Transport | UDP over loopback (127.0.0.1) |
| JVM | Java 21.0.9 LTS (HotSpot, 64-bit, Apple aarch64) |
| Hardware | Apple M-series, 10 logical CPUs |

### How to run

```bash
# 1. Build the server
cd a4/a4-kvstore && mvn clean package -DskipTests

# 2. Build the bench client
cd eval_client && mvn clean package

# 3. Start the server
java -jar a4/a4-kvstore/target/a4-kvstore-1.0-SNAPSHOT.jar 14310 &

# 4. Run the benchmark (default: 100 ops/client)
java -jar eval_client/target/bench-client-1.0-SNAPSHOT.jar 127.0.0.1 14310 100
```

---

## Architecture notes: the `DatagramSocket` vs `DatagramChannel` lesson

An early version of this benchmark used `DatagramSocket.setSoTimeout()` +
`socket.receive()` inside each client worker.  When run with virtual threads
at 1000+ clients, the virtual thread model **collapsed** — throughput dropped
to ~2–5k req/s with errors while native threads ran cleanly at ~77–113k req/s.

**Root cause:** `DatagramSocket` uses `PlainDatagramSocketImpl`, which calls a
native blocking `socketReceive()` system call.  In Java 21, this call is
**not Loom-cooperative** — it **pins** the carrier thread.  A virtual thread
blocked in `socket.receive()` does not unmount from its carrier; the carrier
OS thread is held for the full timeout duration (200 ms).  With 1000 VTs and
10 carrier threads, all 10 carriers are pinned within milliseconds, the
underlying `ForkJoinPool` stalls, and no VT can be scheduled.

**Fix:** Replace `DatagramSocket` with `DatagramChannel` (NIO) + `Selector`.
- Channel is opened in **non-blocking** mode.
- `Selector.select(timeoutMs)` is the blocking call.  In Java 21, `Selector.select()`
  IS integrated with the Loom scheduler — a VT blocked in `select()` **parks**
  and yields its carrier, allowing other VTs to run.
- After `select()` returns (data ready or timeout), a non-blocking `channel.receive()`
  reads the datagram.

This is the correct Loom-idiomatic pattern for UDP I/O with per-operation timeouts.

---

## Results

Measured on Apple M-series (10 logical CPUs), Java 21.0.9, loopback UDP.

```
CONCURR.   MODEL    THROUGHPUT(r/s)   MEAN(ms)    P50(ms)    P99(ms)   ERRORS
---------- -------- -------------- ---------- ---------- ---------- --------
1          NATIVE           3007.8      0.318      0.187      2.400        0
1          VIRTUAL          7512.9      0.128      0.110      0.710        0
10         NATIVE          23682.4      0.402      0.181      4.027        0
10         VIRTUAL         44313.8      0.215      0.188      0.894        0
100        NATIVE          76131.4      1.121      1.010      3.039        0
100        VIRTUAL         65598.0      1.044      0.580      7.425        0
500        NATIVE         126109.2      3.326      2.250     20.720        0
500        VIRTUAL         84334.6      2.605      1.624     19.260        0
1000       NATIVE         112969.7      8.259      7.375     40.886        0
1000       VIRTUAL        131717.7      1.849      1.720      6.234        0
2000       NATIVE          86008.8     22.551     22.745     29.117        0
2000       VIRTUAL        103773.1      2.405      2.293      4.774        0
```

Zero errors at all concurrency levels for both models.

---

## Analysis

### Phase 1 — Low concurrency (1–10 clients): virtual threads faster

At N=1, virtual threads achieve 7.5k req/s vs 3k for native — 2.5x faster at
the same absolute load.  With only one task, neither model is resource-constrained.
The difference is **scheduler overhead**: a native thread calls into the OS for
every context switch; a virtual thread is scheduled by the JVM's `ForkJoinPool`
which is faster for short blocking/unblocking cycles.

At N=10, virtual threads are roughly 2x faster (44k vs 24k req/s) for the same
reason — ten VTs blocking and unblocking in a tight loop produce less scheduling
noise than ten OS threads.

### Phase 2 — Medium concurrency (100–500 clients): native threads catch up

At N=100, the two models converge (76k vs 66k req/s, native slightly ahead).
At N=500, native leads (126k vs 84k req/s).

This is the **Selector contention** regime for virtual threads.  Each of the 500
VTs has its own `Selector`.  When 500 VTs are all calling `selector.select()`
simultaneously, the underlying kernel selector (`kqueue` on macOS) handles 500
concurrent wait registrations.  This is efficient but not zero-cost.  Native
threads at 500 have a full OS thread each and can make direct syscalls without
the Selector indirection — they have more raw parallelism (500 threads vs 10
carriers) and the work is CPU-bound enough that the extra OS threads help.

### Phase 3 — High concurrency (1000–2000 clients): virtual threads dominate

At N=1000, virtual threads lead (132k vs 113k req/s).  At N=2000, virtual
threads lead even more clearly (104k vs 86k req/s) with significantly better
latency: virtual P50 = 2.3 ms vs native P50 = 22.7 ms.

**What limits native threads at 2000?** 2000 OS threads is expensive.  Each
consumes a 1 MB stack and occupies an OS scheduler slot.  The macOS scheduler
must time-slice 2000 threads across 10 CPUs.  Context-switch cost dominates:
each OS thread wastes time waiting for its scheduler quantum.  Mean latency
climbs to 22.5 ms — the OS scheduling delay.

**What limits virtual threads at 2000?** The 10 carrier threads handle 2000
VTs but are not idle — they are saturated scheduling VTs that are ready to run
(i.e., whose `selector.select()` returned with data).  At 2000 concurrent
in-flight ops, the server is handling ~104k req/s; the limiting factor shifts
to the server's UDP receive loop and the loopback stack.  Virtual thread mean
latency stays at 2.4 ms — the actual round-trip time under load — not an OS
scheduling artifact.

### Summary table

| Concurrency | NATIVE (req/s) | VIRTUAL (req/s) | Winner | Native P50 | Virtual P50 |
|---|---|---|---|---|---|
| 1 | 3,008 | 7,513 | **Virtual +150%** | 0.19 ms | 0.11 ms |
| 10 | 23,682 | 44,314 | **Virtual +87%** | 0.18 ms | 0.19 ms |
| 100 | 76,131 | 65,598 | Native +16% | 1.01 ms | 0.58 ms |
| 500 | 126,109 | 84,335 | Native +49% | 2.25 ms | 1.62 ms |
| 1000 | 112,970 | 131,718 | **Virtual +17%** | 7.38 ms | 1.72 ms |
| 2000 | 86,009 | 103,773 | **Virtual +21%** | 22.7 ms | 2.29 ms |

### Key takeaways

1. **Virtual threads are faster at low concurrency** because JVM-level cooperative
   scheduling has lower overhead than OS preemptive scheduling for
   blocking-heavy workloads.

2. **Native threads can be faster at intermediate concurrency** (~100–500) because
   more OS threads = more parallelism, and the per-operation cost of the Selector
   path adds up at medium N.

3. **Virtual threads win decisively at high concurrency** (1000+).  The critical
   differentiator is latency: virtual thread P50 stays at ~1.7–2.3 ms regardless
   of N, while native thread P50 climbs to 7–23 ms as 1000–2000 OS threads
   compete for 10 CPU cores.  This is the OS scheduling overhead made visible.

4. **The I/O API matters as much as the thread model**.  `DatagramSocket` (old
   Java I/O) pins carrier threads and makes virtual threads worse than useless.
   `DatagramChannel` + `Selector` (NIO) is Loom-cooperative.  Code that works
   correctly with `Thread.ofPlatform()` does not automatically benefit from
   `Thread.ofVirtual()` — you must audit every blocking call for carrier pinning.
