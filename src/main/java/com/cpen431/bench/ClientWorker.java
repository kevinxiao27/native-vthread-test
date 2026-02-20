package com.cpen431.bench;

import com.cpen431.a4.proto.KVStoreProto.Msg;
import com.cpen431.a4.proto.KVStoreProto.kvReply;
import com.cpen431.a4.proto.KVStoreProto.kvRequest;
import com.google.protobuf.ByteString;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.zip.CRC32;

/**
 * One concurrent client task.
 *
 * Implements Callable so it can be submitted to any ExecutorService —
 * the executor (fixed platform-thread pool vs virtual-thread executor)
 * is the only thing that changes between the two benchmark modes.
 *
 * Each task opens its own DatagramChannel + Selector for the duration of
 * its ops, then closes them.
 *
 * WHY DatagramChannel + Selector INSTEAD OF DatagramSocket:
 * ---------------------------------------------------------
 * DatagramSocket.receive() with setSoTimeout() delegates to the old
 * PlainDatagramSocketImpl which calls a native blocking socketReceive().
 * In Java 21 Project Loom, this is an uncooperative blocking call that
 * PINS the carrier thread — the virtual thread cannot be unmounted while
 * waiting.  With 1000 VTs and 10 carrier threads (= availableProcessors()),
 * all 10 carriers get pinned within milliseconds, the ForkJoinPool stalls,
 * and no new work can proceed.  This caused the virtual thread collapse
 * observed at 1000+ clients in our benchmarks.
 *
 * DatagramChannel (NIO) with a Selector is Loom-cooperative:
 *   1. Channel is set to NON-BLOCKING mode.
 *   2. Selector.select(timeout) is the blocking call — it does NOT pin a
 *      carrier thread in Java 21; the virtual thread parks and yields its
 *      carrier to other VTs.
 *   3. After select() returns (data ready or timeout), we do a non-blocking
 *      channel.receive() to read the datagram.
 *
 * Each ClientWorker creates one Selector for the lifetime of its ops.
 * The Selector is registered once with OP_READ and reused per-op.
 *
 * Wire format for 0x21 (ADD):
 *   kvRequest.key   = param1 as 4-byte big-endian int
 *   kvRequest.value = param2 as 4-byte big-endian int
 *
 * Expected reply:
 *   kvReply.errCode = 0x00
 *   kvReply.value   = (param1 + param2) as 4-byte big-endian int
 */
public class ClientWorker implements Callable<ClientWorker.Result> {

    static final int  CMD_ADD           = 0x21;
    static final long SOCKET_TIMEOUT_MS = 200;  // per-op timeout passed to Selector.select()
    static final int  MAX_RETRIES       = 2;
    static final int  BUFFER_SIZE       = 4096;

    /** Immutable result returned from call(). */
    public record Result(long[] latenciesNs, int errorCount) {}

    private final InetSocketAddress serverAddr;
    private final int               opsPerClient;
    private final CountDownLatch    startGun;

    public ClientWorker(InetSocketAddress serverAddr,
                        int opsPerClient, CountDownLatch startGun) {
        this.serverAddr   = serverAddr;
        this.opsPerClient = opsPerClient;
        this.startGun     = startGun;
    }

    @Override
    public Result call() {
        long[] lats   = new long[opsPerClient];
        int    errors = 0;
        Random rng    = new Random();

        try (DatagramChannel ch = DatagramChannel.open();
             Selector sel = Selector.open()) {

            ch.bind(null);                      // bind to any ephemeral local port
            ch.configureBlocking(false);        // must be non-blocking to register with Selector
            ch.register(sel, SelectionKey.OP_READ);

            startGun.await();                   // synchronized start across all tasks

            for (int i = 0; i < opsPerClient; i++) {
                int a        = rng.nextInt(100_000);
                int b        = rng.nextInt(100_000);
                int expected = a + b;

                long t0 = System.nanoTime();
                boolean ok = sendAndVerify(ch, sel, a, b, expected);
                long t1 = System.nanoTime();

                lats[i] = t1 - t0;
                if (!ok) errors++;
            }
        } catch (Exception e) {
            errors += opsPerClient; // whole channel failed — count all ops as errors
        }

        return new Result(lats, errors);
    }

    // -----------------------------------------------------------------------

    private boolean sendAndVerify(DatagramChannel ch, Selector sel,
                                  int a, int b, int expected) throws Exception {

        byte[]     msgIdBytes = uuidToBytes(UUID.randomUUID());
        ByteString msgId      = ByteString.copyFrom(msgIdBytes);

        kvRequest req = kvRequest.newBuilder()
                .setCommand(CMD_ADD)
                .setKey(intToByteString(a))
                .setValue(intToByteString(b))
                .build();

        ByteString payload  = req.toByteString();
        long       checksum = crc32(msgId, payload);

        Msg wire = Msg.newBuilder()
                .setMessageID(msgId)
                .setPayload(payload)
                .setCheckSum(checksum)
                .build();

        byte[]     outBytes = wire.toByteArray();
        ByteBuffer inBuf    = ByteBuffer.allocate(BUFFER_SIZE);

        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            // Send (non-blocking send on DatagramChannel is fine — datagrams are atomic)
            ch.send(ByteBuffer.wrap(outBytes), serverAddr);

            // Wait for reply with timeout.
            // Selector.select(timeout) parks the virtual thread (Loom-cooperative),
            // releasing the carrier for other VTs.
            sel.select(SOCKET_TIMEOUT_MS);
            sel.selectedKeys().clear();

            // Non-blocking receive
            inBuf.clear();
            SocketAddress from = ch.receive(inBuf);
            if (from == null) continue; // timed out — retry

            inBuf.flip();
            byte[] inData = new byte[inBuf.remaining()];
            inBuf.get(inData);

            Msg resp;
            try {
                resp = Msg.parseFrom(inData);
            } catch (Exception ignored) {
                continue;
            }

            long expectedCs = crc32(resp.getMessageID(), resp.getPayload());
            if (expectedCs != resp.getCheckSum()) continue;

            if (!resp.getMessageID().equals(msgId)) continue;

            kvReply reply = kvReply.parseFrom(resp.getPayload());
            if (reply.getErrCode() != 0x00) return false;

            int result = byteStringToInt(reply.getValue());
            return result == expected;
        }
        return false;
    }

    // -----------------------------------------------------------------------
    // Helpers

    private static ByteString intToByteString(int v) {
        return ByteString.copyFrom(ByteBuffer.allocate(4).putInt(v).array());
    }

    private static int byteStringToInt(ByteString bs) {
        return ByteBuffer.wrap(bs.toByteArray()).getInt();
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static long crc32(ByteString id, ByteString payload) {
        CRC32 crc = new CRC32();
        crc.update(id.toByteArray());
        crc.update(payload.toByteArray());
        return crc.getValue();
    }
}
