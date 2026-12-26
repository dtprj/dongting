/*
 * Copyright The Dongting Project
 *
 * The Dongting Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package com.github.dtprj.dongting.net;

import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.codec.CodecException;
import com.github.dtprj.dongting.codec.CopyDecoderCallback;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.DtPacket;
import com.github.dtprj.dongting.codec.RefBufferDecoderCallback;
import com.github.dtprj.dongting.common.DtException;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.WaitUtil;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.HashMap;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class NioServerTest {
    private static final int CMD_IO_PING = 3000;
    private static final int CMD_BIZ_PING1 = 3001;
    private static final int CMD_BIZ_PING2 = 3002;

    private static final int PORT = TestPorts.getPort();

    private NioServer server;

    static class SleepPingProcessor extends NioServer.PingProcessor {

        private final int sleep;

        public SleepPingProcessor(int sleep) {
            this.sleep = sleep;
        }

        @Override
        public WritePacket process(ReadPacket packet, ReqContext reqContext) {
            if (sleep > 0) {
                try {
                    Thread.sleep(sleep);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            return super.process(packet, reqContext);
        }
    }

    private void setupServer(Consumer<NioServerConfig> consumer) {
        NioServerConfig c = new NioServerConfig();
        c.port = PORT;
        if (consumer != null) {
            consumer.accept(c);
        }
        server = new NioServer(c);
        server.register(CMD_IO_PING, new NioServer.PingProcessor(), null);
        server.register(CMD_BIZ_PING1, new NioServer.PingProcessor());
        server.register(CMD_BIZ_PING2, new ReqProcessor() {

            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                ByteBuffer buf = (ByteBuffer) packet.getBody();
                ByteBufferWritePacket resp = new ByteBufferWritePacket(buf);
                resp.respCode = CmdCodes.SUCCESS;
                return resp;
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new IoFullPackByteBufferDecoderCallback();
            }
        });
    }

    @AfterEach
    public void teardown() {
        TestUtil.stop(server);
    }

    @Test
    public void simpleTest() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> setupServer(c -> c.bizThreads = 0));
        setupServer(null);
        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(30000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            simpleTest(CMD_IO_PING, in, out, 2);
            simpleTest(CMD_BIZ_PING1, in, out, 3);
            simpleTest(CMD_BIZ_PING2, in, out, 4);
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void packetWriteTimeoutTest() throws Exception {
        setupServer(c -> {
            c.ioThreads = 1;
            c.selectTimeout = tick(10_000);
            c.cleanInterval = tick(10_000);
        });
        NioWorker worker = server.workers[0];
        worker.maxWriteProgressNanos = TimeUnit.MILLISECONDS.toNanos(tick(30));
        server.start();
        try (Socket s = new Socket("127.0.0.1", PORT)) {
            s.setSoTimeout(tick(2000));
            s.setReceiveBufferSize(4096);
            DataInputStream in = new DataInputStream(s.getInputStream());
            handshake(in, new DataOutputStream(s.getOutputStream()));
            DtChannel channel = server.getClients().values().iterator().next();
            channel.getChannel().socket().setSendBufferSize(4096);

            ByteBuffer body = ByteBuffer.allocate(IoChannelQueue.MAX_BUFFER_SIZE * 2);
            ByteBufferWritePacket packet = new ByteBufferWritePacket(body);
            packet.command = Commands.CMD_PING;
            RpcFuture<Void> future = new RpcFuture<>();
            server.sendOneWay(channel, packet, new DtTime(tick(5), TimeUnit.SECONDS), future);
            assertTrue(in.read() >= 0); // stop reading after the first byte
            ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(tick(2), TimeUnit.SECONDS));
            assertEquals(NetTimeoutException.class, DtUtil.rootCause(ex).getClass());
            assertFalse(channel.getChannel().isOpen());
            assertTrue(packet.cleaned);
            assertNull(worker.workerStatus.writeListHead);
            assertEquals(0, worker.workerStatus.packetsToWrite);
        }
    }

    @ParameterizedTest
    @CsvSource({"1, 0", "3, 9223372036854775807", "0, 0"})
    public void packetDecodeTimeoutTest(int packetType, long timeoutNanos) throws Exception {
        setupServer(c -> {
            c.cleanInterval = 1;
            c.selectTimeout = 1;
        });
        for (NioWorker worker : server.workers) {
            worker.maxPacketDecodeNanos = TimeUnit.MILLISECONDS.toNanos(tick(10));
        }
        AtomicReference<RefBuffer> partialBody = new AtomicReference<>();
        server.register(4000, new NioServer.PingProcessor() {
            @Override
            public DecoderCallback<RefBuffer> createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback() {
                    @Override
                    public void doDecode(DecodeContext context, ByteBuffer buffer, int bodyLen, int currentPos) {
                        super.doDecode(context, buffer, bodyLen, currentPos);
                        partialBody.set(getResult(context));
                    }
                };
            }
        }, null);
        server.start();
        try (Socket s = new Socket("127.0.0.1", PORT)) {
            s.setSoTimeout(tick(2000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            DtPacket.Packet.Builder builder = DtPacket.Packet.newBuilder()
                    .setPacketType(packetType).setCommand(4000).setSeq(2).setTimeout(timeoutNanos);
            ByteString bytes = ByteString.copyFrom(new byte[1024]);
            if (packetType == 0) {
                builder.setExtra(bytes);
            } else {
                builder.setBody(bytes);
            }
            byte[] packet = builder.build().toByteArray();
            out.writeInt(packet.length);
            out.write(packet, 0, packet.length - 1);
            out.flush();
            assertEquals(-1, in.read());
            if (packetType != 0) {
                assertNotNull(partialBody.get());
                // buffer is released by io thread after socket close, may be later than EOF
                WaitUtil.waitUtil(() -> partialBody.get().isReleased());
            }
        }
    }

    @Test
    public void decodeFailThenSlowSkipTest() throws Exception {
        setupServer(c -> {
            c.cleanInterval = 1;
            c.selectTimeout = 1;
        });
        for (NioWorker worker : server.workers) {
            worker.maxPacketDecodeNanos = TimeUnit.MILLISECONDS.toNanos(tick(30));
        }
        server.register(4000, new NioServer.PingProcessor() {
            @Override
            public DecoderCallback<RefBuffer> createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback() {
                    @Override
                    public void doDecode(DecodeContext context, ByteBuffer buffer, int bodyLen, int currentPos) {
                        super.doDecode(context, buffer, bodyLen, currentPos);
                        throw new CodecException("mock decode fail");
                    }
                };
            }
        }, null);
        server.start();
        try (Socket s = new Socket("127.0.0.1", PORT)) {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(2000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            DtPacket.Packet reqPacket = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                    .setSeq(2)
                    .setCommand(4000)
                    .setBody(ByteString.copyFrom(new byte[1024]))
                    .setTimeout(Duration.ofSeconds(10).toNanos())
                    .build();
            byte[] packet = reqPacket.toByteArray();
            out.writeInt(packet.length);
            // header + first body bytes: decode fails, server switches to skip mode
            out.write(packet, 0, 64);
            out.flush();

            // drain the DECODE_ERROR response, its content is asserted by cancelDecodeTest
            int len = in.readInt();
            in.readFully(new byte[len]);

            // drip a few chunks: bytes keep arriving after the decode failure, but the packet
            // is never completed, so decode timeout must close the channel.
            // the decode timeout (tick(30)) must stay longer than the response drain plus these drip writes
            for (int i = 0; i < 3; i++) {
                Thread.sleep(tick(1));
                out.write(packet, 64 + i * 64, 64);
                out.flush();
            }
            assertEquals(-1, in.read());
        }
    }

    @Test
    public void frameCompleteLeaveDecodeListTest() throws Exception {
        setupServer(null);
        server.start();
        try (Socket s = new Socket("127.0.0.1", PORT)) {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(2000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            simpleTest(CMD_IO_PING, in, out, 2);
            // the response is received, so the frame is fully parsed and the channel
            // must have left the decode list, or idle channels would be closed by timeout
            for (NioWorker worker : server.workers) {
                assertNull(worker.workerStatus.decodeListHead);
            }
        }
    }

    @Test
    public void lengthPrefixStallDecodeTimeoutTest() throws Exception {
        setupServer(c -> {
            c.cleanInterval = 1;
            c.selectTimeout = 1;
        });
        for (NioWorker worker : server.workers) {
            worker.maxPacketDecodeNanos = TimeUnit.MILLISECONDS.toNanos(tick(10));
        }
        server.start();
        try (Socket s = new Socket("127.0.0.1", PORT)) {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(2000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            // 2 bytes of the 4-byte length prefix, then stall: decode timeout must
            // cover the length prefix phase and close the channel
            out.write(new byte[]{0, 0});
            out.flush();
            assertEquals(-1, in.read());
        }
    }

    private static final AtomicLong TEST_UUID = new AtomicLong();

    private static void handshake(DataInputStream in, DataOutputStream out) throws Exception {
        handshake(in, out, TEST_UUID.incrementAndGet(), 0);
    }

    private static void handshake(DataInputStream in, DataOutputStream out, long uuid1, long uuid2) throws Exception {
        DtPacket.Handshake handshakeBody = DtPacket.Handshake.newBuilder()
                .setMagic1(HandshakeBody.MAGIC1)
                .setMagic2(HandshakeBody.MAGIC2)
                .setMajorVersion(DtUtil.RPC_MAJOR_VER)
                .setMinorVersion(DtUtil.RPC_MINOR_VER)
                .setProcessInfo(DtPacket.ProcessInfo.newBuilder().setUuid1(uuid1).setUuid2(uuid2).build())
                .build();
        DtPacket.Packet reqPacket = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                .setSeq(1)
                .setCommand(Commands.CMD_HANDSHAKE)
                .setBody(handshakeBody.toByteString())
                .setTimeout(Duration.ofSeconds(10).toNanos())
                .build();
        byte[] reqPacketBytes = reqPacket.toByteArray();
        out.writeInt(reqPacketBytes.length);
        out.write(reqPacketBytes);
        out.flush();

        int len = in.readInt();
        byte[] resp = new byte[len];
        in.readFully(resp);
        DtPacket.Packet packet = DtPacket.Packet.parseFrom(resp);
        assertEquals(PacketType.TYPE_RESP, packet.getPacketType());
        assertEquals(CmdCodes.SUCCESS, packet.getRespCode());
    }

    private static void simpleTest(int cmd, DataInputStream in, DataOutputStream out, int seq) throws Exception {
        byte[] bs = new byte[new Random().nextInt(3000)];
        DtPacket.Packet reqPacket = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                .setSeq(seq)
                .setCommand(cmd)
                .setBody(ByteString.copyFrom(bs))
                .setTimeout(Duration.ofSeconds(10).toNanos())
                .build();
        byte[] reqPacketBytes = reqPacket.toByteArray();
        out.writeInt(reqPacketBytes.length);
        out.write(reqPacketBytes);
        out.flush();

        int len = in.readInt();
        byte[] resp = new byte[len];
        in.readFully(resp);
        DtPacket.Packet packet = DtPacket.Packet.parseFrom(resp);
        assertEquals(PacketType.TYPE_RESP, packet.getPacketType());
        assertEquals(CmdCodes.SUCCESS, packet.getRespCode());
        assertArrayEquals(bs, packet.getBody().toByteArray());
    }

    @Test
    public void generalTest() throws Exception {
        setupServer(null);
        server.start();
        generalTest(200, 0, 5000, null);
    }

    private void generalTest(long millis, int innerLoop, int maxBodySize,
                             BiConsumer<DataOutputStream, byte[]> writer) throws Exception {
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(10000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            Random r = new Random();
            DtTime t = new DtTime();
            handshake(in, out);
            int seq = 0;
            while (t.elapse(TimeUnit.MILLISECONDS) < millis) {
                int count = innerLoop <= 0 ? r.nextInt(10) + 1 : innerLoop;
                HashMap<Integer, byte[]> map = new HashMap<>();
                for (int i = 0; i < count; i++) {
                    if (r.nextDouble() < 0.05) {
                        //empty test
                        map.put(seq + i, new byte[]{});
                    } else {
                        byte[] bs = new byte[r.nextInt(maxBodySize)];
                        r.nextBytes(bs);
                        map.put(seq + i, bs);
                    }
                }
                for (int i = 0; i < count; i++) {
                    DtPacket.Packet packet = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                            .setSeq(seq + i)
                            .setCommand(CMD_IO_PING + (i % 3))
                            .setBody(ByteString.copyFrom(map.get(seq + i)))
                            .setTimeout(Duration.ofSeconds(10).toNanos())
                            .build();
                    byte[] bs = packet.toByteArray();
                    if (writer == null) {
                        out.writeInt(bs.length);
                        out.write(bs);
                    } else {
                        writer.accept(out, bs);
                    }
                }
                seq += count;
                out.flush();
                for (int i = 0; i < count; i++) {
                    int len = in.readInt();
                    byte[] resp = new byte[len];
                    in.readFully(resp);
                    DtPacket.Packet packet = DtPacket.Packet.parseFrom(resp);
                    assertEquals(PacketType.TYPE_RESP, packet.getPacketType());
                    assertEquals(CmdCodes.SUCCESS, packet.getRespCode());
                    byte[] expect = map.get(packet.getSeq());
                    if (expect.length != 0) {
                        assertArrayEquals(expect, packet.getBody().toByteArray());
                    } else {
                        assertNotNull(packet.getBody());
                    }
                }
            }
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void multiClientTest() throws Exception {
        setupServer(null);
        server.start();
        final int threads = 100;
        AtomicInteger fail = new AtomicInteger(0);
        Thread[] ts = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            Runnable r = () -> {
                try {
                    generalTest(500, 0, 5000, null);
                } catch (Throwable e) {
                    BugLog.log(e);
                    fail.incrementAndGet();
                }
            };
            ts[i] = new Thread(r);
            ts[i].start();
        }
        for (int i = 0; i < threads; i++) {
            ts[i].join(10000);
        }
        assertEquals(0, fail.get());
    }

    @Test
    public void clientReadBlockTest() throws Exception {
        setupServer(null);
        server.start();
        generalTest(10, 100, 1024 * 1024, null);
    }

    @Test
    public void clientSlowWriteTest() throws Exception {
        setupServer(null);
        server.start();
        Random r = new Random();
        generalTest(100, 2, 4096, (out, data) -> {
            try {
                int len = data.length;
                out.write(len >>> 24);
                out.flush();
                Thread.sleep(1);
                out.write((len >>> 16) & 0xFF);
                out.flush();
                Thread.sleep(1);
                out.write((len >>> 8) & 0xFF);
                out.flush();
                Thread.sleep(1);
                out.write(len & 0xFF);
                out.flush();
                Thread.sleep(1);

                for (byte datum : data) {
                    out.write(datum);
                    if (r.nextDouble() < 0.1) {
                        out.flush();
                        Thread.sleep(1);
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static int invoke(int seq, int command, int bodySize, DataInputStream in, DataOutputStream out) throws Exception {
        byte[] bs = sendReqOnly(seq, command, bodySize, out);

        int len = in.readInt();
        byte[] resp = new byte[len];
        in.readFully(resp);
        DtPacket.Packet packet = DtPacket.Packet.parseFrom(resp);
        assertEquals(PacketType.TYPE_RESP, packet.getPacketType());
        if (packet.getRespCode() == CmdCodes.SUCCESS) {
            assertArrayEquals(bs, packet.getBody().toByteArray());
        }
        return packet.getRespCode();
    }

    private static byte[] sendReqOnly(int seq, int command, int bodySize, DataOutputStream out) throws Exception {
        byte[] bs = new byte[bodySize];
        ThreadLocalRandom.current().nextBytes(bs);
        DtPacket.Packet packet = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                .setSeq(seq)
                .setCommand(command)
                .setBody(ByteString.copyFrom(bs))
                .setTimeout(Duration.ofSeconds(tick(1)).toNanos())
                .build();
        byte[] packetBytes = packet.toByteArray();
        out.writeInt(packetBytes.length);
        out.write(packetBytes);
        out.flush();
        return bs;
    }

    @Test
    public void badCommandTest() throws Exception {
        setupServer(null);
        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(1000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            int code = invoke(1, 12323434, 5000, in, out);
            assertEquals(CmdCodes.COMMAND_NOT_SUPPORT, code);
        } finally {
            DtUtil.close(s);
        }
    }

    private static class InvokeThread extends Thread {
        private final int bodySize;
        AtomicInteger result = new AtomicInteger(-1);
        private final CountDownLatch latch1 = new CountDownLatch(1);
        private final CountDownLatch latch2 = new CountDownLatch(1);

        public InvokeThread(int bodySize) {
            this.bodySize = bodySize;
        }

        @Override
        public void run() {
            try (Socket s = new Socket("127.0.0.1", PORT)) {
                s.setSoTimeout(tick(1000));
                s.setTcpNoDelay(true);
                DataInputStream in = new DataInputStream(s.getInputStream());
                DataOutputStream out = new DataOutputStream(s.getOutputStream());
                handshake(in, out);
                latch1.countDown();
                latch2.await();
                int code = invoke(1, 50000, bodySize, in, out);
                result.set(code);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        public void waitHandshake() throws InterruptedException {
            latch1.await();
        }

        public void notifyInvoke() {
            latch2.countDown();
        }
    }

    @Test
    public void flowControlTest1() throws Exception {
        setupServer(c -> {
            c.maxInRequests = 1;
            c.bizThreads = 1;
            c.maxInBytes = 10000;
        });
        server.register(50000, new SleepPingProcessor(Tick.tick(25)));
        server.start();
        InvokeThread t1 = new InvokeThread(100);
        InvokeThread t2 = new InvokeThread(100);
        InvokeThread t3 = new InvokeThread(100);
        t1.start();
        t1.waitHandshake();
        t2.start();
        t2.waitHandshake();
        t3.start();
        t3.waitHandshake();

        t1.notifyInvoke();
        t2.notifyInvoke();
        t3.notifyInvoke();

        t1.join(2000);
        t2.join(2000);
        t3.join(2000);
        assertEquals(CmdCodes.FLOW_CONTROL * 2, t1.result.get() + t2.result.get() + t3.result.get());
    }

    @Test
    public void flowControlTest2() throws Exception {
        setupServer(c -> {
            c.maxInRequests = 100;
            c.bizThreads = 1;
            c.maxInBytes = 10000;
        });
        server.register(50000, new SleepPingProcessor(Tick.tick(25)));
        server.start();
        InvokeThread t1 = new InvokeThread(6000);
        InvokeThread t2 = new InvokeThread(6000);
        t1.start();
        t1.waitHandshake();
        t2.start();
        t2.waitHandshake();
        t1.notifyInvoke();
        t2.notifyInvoke();
        t1.join(2000);
        t2.join(2000);
        assertEquals(CmdCodes.FLOW_CONTROL, t1.result.get() + t2.result.get());
    }

    @Test
    public void badDecoderTest() throws Exception {
        setupServer(null);
        server.register(10001, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                return null;
            }

            @Override
            public DecoderCallback<Object> createDecoderCallback(int command, DecodeContext context) {
                return new CopyDecoderCallback<>() {
                    @Override
                    public void decode(ByteBuffer buffer) {
                        throw new ArrayIndexOutOfBoundsException();
                    }

                    @Override
                    public Object getResult(DecodeContext context) {
                        return null;
                    }
                };
            }
        });

        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(1000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);

            assertEquals(CmdCodes.SUCCESS, invoke(1, CMD_IO_PING, 5000, in, out));

            assertEquals(CmdCodes.SYS_ERROR, invoke(2, 10001, 5000, in, out));

            assertEquals(CmdCodes.SUCCESS, invoke(3, CMD_IO_PING, 5000, in, out));
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void cancelDecodeTest() throws Exception {
        setupServer(null);
        server.register(10001, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                return null;
            }

            @Override
            public DecoderCallback<Object> createDecoderCallback(int command, DecodeContext context) {
                return new CopyDecoderCallback<>() {
                    @Override
                    public void decode(ByteBuffer buffer) {
                        throw new CodecException("cancel decode");
                    }

                    @Override
                    public Object getResult(DecodeContext context) {
                        return null;
                    }
                };
            }
        });

        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(1000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);

            assertEquals(CmdCodes.SUCCESS, invoke(1, CMD_IO_PING, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(2, CMD_BIZ_PING1, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(3, CMD_BIZ_PING2, 5000, in, out));

            sendReqOnly(4, 10001, 5000, out);
            int len4 = in.readInt();
            byte[] resp4 = new byte[len4];
            in.readFully(resp4);
            DtPacket.Packet packet4 = DtPacket.Packet.parseFrom(resp4);
            assertEquals(PacketType.TYPE_RESP, packet4.getPacketType());
            assertEquals(CmdCodes.DECODE_ERROR, packet4.getRespCode());

            assertEquals(CmdCodes.SUCCESS, invoke(5, CMD_IO_PING, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(6, CMD_BIZ_PING1, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(7, CMD_BIZ_PING2, 5000, in, out));

        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void badProcessorTest() throws Exception {
        setupServer(null);
        server.register(10001, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                throw new ArrayIndexOutOfBoundsException();
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback();
            }
        }, null);
        server.register(10002, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                throw new ArrayIndexOutOfBoundsException();
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback();
            }
        });
        server.register(10003, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                return null;
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback();
            }
        }, null);
        server.register(10004, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                return null;
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback();
            }
        });
        AtomicReference<ReqContext> written = new AtomicReference<>();
        server.register(10005, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext ctx) {
                ctx.writeRespInBizThreads(super.process(packet, ctx));
                written.set(ctx);
                return new EmptyBodyRespPacket(CmdCodes.SYS_ERROR);
            }
        }, null);
        server.start();

        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(5000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            int seq = 0;
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_IO_PING, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_BIZ_PING1, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_BIZ_PING2, 5000, in, out));

            assertEquals(CmdCodes.SYS_ERROR, invoke(++seq, 10001, 5000, in, out));
            assertEquals(CmdCodes.SYS_ERROR, invoke(++seq, 10002, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, 10005, 16, in, out));
            EmptyBodyRespPacket extra = new EmptyBodyRespPacket(CmdCodes.SYS_ERROR);
            assertThrows(IllegalStateException.class, () -> written.get().writeRespInBizThreads(extra));
            assertEquals(0, extra.seq);

            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_IO_PING, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_BIZ_PING1, 5000, in, out));
            assertEquals(CmdCodes.SUCCESS, invoke(++seq, CMD_BIZ_PING2, 5000, in, out));

            s.setSoTimeout(tick(10));
            assertThrows(SocketTimeoutException.class, () -> invoke(123456, 10003, 5000, in, out));
        } finally {
            DtUtil.close(s);
        }
        s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(10));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            assertThrows(SocketTimeoutException.class, () -> invoke(10003, 10004, 5000, in, out));
        } finally {
            DtUtil.close(s);
        }
        s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(tick(10));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            assertThrows(SocketTimeoutException.class, () -> invoke(10004, 10004, 5000, in, out));
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void testRegisterAfterStart() {
        setupServer(null);
        server.start();
        assertThrows(DtException.class, () -> server.register(12345, new NioServer.PingProcessor()));
        assertThrows(DtException.class, () -> server.register(12345, new NioServer.PingProcessor(), null));
    }

    @Test
    public void asyncProcessorTest() throws Exception {
        setupServer(null);
        server.register(3333, new ReqProcessor() {
            @Override
            public WritePacket process(ReadPacket packet, ReqContext reqContext) {
                Thread t = new Thread(() -> {
                    RefBufWritePacket resp = new RefBufWritePacket((RefBuffer) packet.getBody());
                    resp.respCode = CmdCodes.SUCCESS;
                    reqContext.writeRespInBizThreads(resp);
                });
                t.start();
                return null;
            }

            @Override
            public DecoderCallback createDecoderCallback(int command, DecodeContext context) {
                return new RefBufferDecoderCallback();
            }
        });
        server.start();

        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setTcpNoDelay(true);
            s.setSoTimeout(500);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            handshake(in, out);
            assertEquals(CmdCodes.SUCCESS, invoke(1, 3333, 5000, in, out));
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void handshakeTest1() throws Exception {
        setupServer(null);
        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setSoTimeout(3000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());

            DtPacket.Handshake handshakeBody = DtPacket.Handshake.newBuilder()
                    .setMagic1(HandshakeBody.MAGIC2) // reverse magic1 and magic2
                    .setMagic2(HandshakeBody.MAGIC1)
                    .setMajorVersion(DtUtil.RPC_MAJOR_VER)
                    .setMinorVersion(DtUtil.RPC_MINOR_VER)
                    .build();
            DtPacket.Packet reqPacket = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                    .setSeq(1)
                    .setCommand(Commands.CMD_HANDSHAKE)
                    .setBody(handshakeBody.toByteString())
                    .setTimeout(Duration.ofSeconds(10).toNanos())
                    .build();
            byte[] reqPacketBytes = reqPacket.toByteArray();
            out.writeInt(reqPacketBytes.length);
            out.write(reqPacketBytes);
            out.flush();

            try {
                in.readInt();
                fail();
            } catch (EOFException e) {
            }
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void handshakeTest2() throws Exception {
        setupServer(c -> {
            c.selectTimeout = 0; // the default timeout must still wake the idle worker
            c.cleanInterval = 0;
        });
        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        long oldTimeout = NioWorker.incomingConnectTimeout;
        NioWorker.incomingConnectTimeout = 1000 * 1000; // 1ms
        try {
            s.setSoTimeout(3000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());

            out.writeInt(100);
            out.flush();

            try {
                in.readInt();
                fail();
            } catch (EOFException e) {
            }
        } finally {
            NioWorker.incomingConnectTimeout = oldTimeout;
            DtUtil.close(s);
        }
    }

    @Test
    public void handshakeTest3() throws Exception {
        setupServer(null);
        server.start();
        Socket s = new Socket("127.0.0.1", PORT);
        try {
            s.setSoTimeout(tick(1000));
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());

            // processInfo is missing, the handshake is invalid
            DtPacket.Handshake handshakeBody = DtPacket.Handshake.newBuilder()
                    .setMagic1(HandshakeBody.MAGIC1)
                    .setMagic2(HandshakeBody.MAGIC2)
                    .setMajorVersion(DtUtil.RPC_MAJOR_VER)
                    .setMinorVersion(DtUtil.RPC_MINOR_VER)
                    .build();
            DtPacket.Packet reqPacket = DtPacket.Packet.newBuilder().setPacketType(PacketType.TYPE_REQ)
                    .setSeq(1)
                    .setCommand(Commands.CMD_HANDSHAKE)
                    .setBody(handshakeBody.toByteString())
                    .setTimeout(Duration.ofSeconds(10).toNanos())
                    .build();
            byte[] reqPacketBytes = reqPacket.toByteArray();
            out.writeInt(reqPacketBytes.length);
            out.write(reqPacketBytes);
            out.flush();

            // the socket should be really closed, so read gets EOF instead of timeout
            assertEquals(-1, in.read());
        } finally {
            DtUtil.close(s);
        }
    }

    @Test
    public void handshakeTest4() throws Exception {
        setupServer(null);
        server.start();
        Socket s1 = new Socket("127.0.0.1", PORT);
        Socket s2 = new Socket("127.0.0.1", PORT);
        try {
            s1.setSoTimeout(tick(1000));
            s2.setSoTimeout(tick(1000));
            s1.setTcpNoDelay(true);
            s2.setTcpNoDelay(true);
            DataInputStream in1 = new DataInputStream(s1.getInputStream());
            DataOutputStream out1 = new DataOutputStream(s1.getOutputStream());
            DataInputStream in2 = new DataInputStream(s2.getInputStream());
            DataOutputStream out2 = new DataOutputStream(s2.getOutputStream());

            // same uuid means the same client re-connects, the stale channel should be closed
            handshake(in1, out1, 7777L, 7777L);
            handshake(in2, out2, 7777L, 7777L);
            assertEquals(-1, in1.read());
            // the mapping must point to the new channel and survive the stale channel's delayed cleanup
            DtChannel c = server.getClients().get(new UUID(7777L, 7777L));
            assertNotNull(c);
            assertTrue(c.getChannel().isOpen());
            simpleTest(CMD_IO_PING, in2, out2, 2);
            DtUtil.close(s2);
            WaitUtil.waitUtil(() -> server.getClients().isEmpty());
        } finally {
            DtUtil.close(s1);
            DtUtil.close(s2);
        }
    }

    @Test
    public void acceptAfterWorkerStopTest() throws Exception {
        setupServer(null);
        server.start();
        TestUtil.stop(server);
        SocketChannel sc = SocketChannel.open();
        server.workers[0].newChannelAccept(sc);
        assertFalse(sc.isOpen());
    }
}
