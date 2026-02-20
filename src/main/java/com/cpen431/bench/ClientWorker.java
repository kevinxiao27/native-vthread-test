package com.cpen431.bench;

import com.cpen431.a4.proto.KVStoreProto.Msg;
import com.cpen431.a4.proto.KVStoreProto.kvReply;
import com.cpen431.a4.proto.KVStoreProto.kvRequest;
import com.google.protobuf.ByteString;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.zip.CRC32;

/**
 * One concurrent client.  Opens its own DatagramSocket, sends OPS_PER_CLIENT
 * addition requests (command 0x21) to the server, and records per-op latency.
 *
 * Wire format for 0x21 (ADD):
 *   kvRequest.key   = param1 as 4-byte big-endian int
 *   kvRequest.value = param2 as 4-byte big-endian int
 *
 * Expected reply:
 *   kvReply.errCode = 0x00
 *   kvReply.value   = (param1 + param2) as 4-byte big-endian int
 */
public class ClientWorker implements Runnable {

    static final int CMD_ADD        = 0x21;
    static final int SOCKET_TIMEOUT = 100;   // ms per receive attempt
    static final int MAX_RETRIES    = 1;     // no retry — drops counted as errors
    static final int BUFFER_SIZE    = 4096;

    private final InetAddress serverAddr;
    private final int         serverPort;
    private final int         opsPerClient;
    private final CountDownLatch startGun;   // all threads start simultaneously

    // Written by run(), read by BenchRunner after thread completes
    volatile long[] latenciesNs;
    volatile int    errorCount;

    public ClientWorker(InetAddress serverAddr, int serverPort,
                        int opsPerClient, CountDownLatch startGun) {
        this.serverAddr   = serverAddr;
        this.serverPort   = serverPort;
        this.opsPerClient = opsPerClient;
        this.startGun     = startGun;
    }

    @Override
    public void run() {
        long[] lats   = new long[opsPerClient];
        int    errors = 0;
        Random rng    = new Random();

        try (DatagramSocket sock = new DatagramSocket()) {
            sock.setSoTimeout(SOCKET_TIMEOUT);

            startGun.await();   // synchronized start

            for (int i = 0; i < opsPerClient; i++) {
                int a = rng.nextInt(100_000);
                int b = rng.nextInt(100_000);
                int expected = a + b;

                long t0 = System.nanoTime();
                boolean ok = sendAndVerify(sock, a, b, expected);
                long t1 = System.nanoTime();

                lats[i] = t1 - t0;
                if (!ok) errors++;
            }
        } catch (Exception e) {
            errors += opsPerClient; // whole socket failed
        }

        latenciesNs = lats;
        errorCount  = errors;
    }

    // -----------------------------------------------------------------------

    private boolean sendAndVerify(DatagramSocket sock, int a, int b, int expected) {
        byte[] msgIdBytes = uuidToBytes(UUID.randomUUID());
        ByteString msgId  = ByteString.copyFrom(msgIdBytes);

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

        byte[] outBytes = wire.toByteArray();
        DatagramPacket outPkt = new DatagramPacket(outBytes, outBytes.length, serverAddr, serverPort);

        byte[] inBuf = new byte[BUFFER_SIZE];
        DatagramPacket inPkt = new DatagramPacket(inBuf, inBuf.length);

        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            try {
                sock.send(outPkt);
                sock.receive(inPkt);

                byte[] inData = Arrays.copyOf(inBuf, inPkt.getLength());
                Msg resp = Msg.parseFrom(inData);

                // Verify response checksum
                long expectedCs = crc32(resp.getMessageID(), resp.getPayload());
                if (expectedCs != resp.getCheckSum()) continue;

                // Must echo back the same message ID
                if (!resp.getMessageID().equals(msgId)) continue;

                kvReply reply = kvReply.parseFrom(resp.getPayload());
                if (reply.getErrCode() != 0x00) return false;

                int result = byteStringToInt(reply.getValue());
                return result == expected;

            } catch (Exception ignored) {
                // timeout or parse error → retry
            }
        }
        return false; // all retries exhausted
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
