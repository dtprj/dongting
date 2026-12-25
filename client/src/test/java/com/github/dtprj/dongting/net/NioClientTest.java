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
import com.github.dtprj.dongting.codec.BytesDecoderCallback;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.DtPacket;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.RefBufferDecoderCallback;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.MockRuntimeException;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
@SuppressWarnings("Convert2Diamond")
public class NioClientTest {
    private static final DtLog log = DtLogs.getLogger(NioClientTest.class);

    private static final int PORT1 = TestPorts.getPort();
    private static final int PORT2 = TestPorts.getPort(1);

    private BioServer server1;
    private BioServer server2;
    private NioClient client;

    private static class BioServer implements AutoCloseable {
        private final ServerSocket ss;
        private final ArrayList<Socket> sockets = new ArrayList<>();
        private volatile boolean stop;
        private long sleep;
        private int resultCode = CmdCodes.SUCCESS;
        private volatile boolean stallResponse;
        private final boolean handshakeTest;

        public BioServer(int port) throws Exception {
            this(port, false);
        }

        public BioServer(int port, boolean handshakeTest) throws Exception {
            ss = new ServerSocket();
            ss.setReuseAddress(true);
            ss.bind(new InetSocketAddress(port));
            new Thread(this::runAcceptThread).start();
            this.handshakeTest = handshakeTest;
        }

        public void runAcceptThread() {
            while (!stop) {
                try {
                    Socket s = ss.accept();
                    sockets.add(s);
                    s.setSoTimeout(tick(1000));
                    ArrayBlockingQueue<DtPacket.Packet> queue = new ArrayBlockingQueue<>(100);
                    Thread readThread = new Thread(() -> runReadThread(s, queue));
                    Thread writeThread = new Thread(() -> runWriteThread(s, queue));
                    readThread.start();
                    writeThread.start();
                } catch (Throwable e) {
                    log.error("", e);
                }
            }
        }

        public void runReadThread(Socket s, ArrayBlockingQueue<DtPacket.Packet> queue) {
            DataInputStream in = null;
            try {
                in = new DataInputStream(s.getInputStream());
                while (!stop) {
                    int len = in.readInt();
                    byte[] data = new byte[len];
                    in.readFully(data);
                    DtPacket.Packet pbPacket = DtPacket.Packet.parseFrom(data);
                    queue.put(pbPacket);
                }
            } catch (EOFException e) {
                // ignore
            } catch (Throwable e) {
                log.error("", e);
            } finally {
                DtUtil.close(in);
            }
        }

        public void runWriteThread(Socket s, ArrayBlockingQueue<DtPacket.Packet> queue) {
            DataOutputStream out = null;
            try {
                out = new DataOutputStream(s.getOutputStream());
                boolean handshake = false;
                while (!stop) {
                    if (handshake && queue.size() > 1) {
                        ArrayList<DtPacket.Packet> list = new ArrayList<>();
                        queue.drainTo(list);
                        // shuffle
                        for (int i = list.size() - 1; i >= 0; i--) {
                            writePacket(out, list.get(i));
                        }
                    } else {
                        DtPacket.Packet packet = queue.take();
                        if (!handshakeTest || handshake) {
                            writePacket(out, packet);
                        } else {
                            writeHandshakeResp(out, packet);
                            handshake = true;
                        }
                    }
                }
            } catch (InterruptedException e) {
                // ignore
            } catch (Throwable e) {
                log.error("", e);
            } finally {
                DtUtil.close(out);
            }
        }

        private void writeHandshakeResp(DataOutputStream out, DtPacket.Packet packet) throws Exception {
            DtPacket.Handshake h1 = DtPacket.Handshake.parseFrom(packet.getBody());
            DtPacket.Config c1 = h1.getConfig();
            DtPacket.Config c2 = DtPacket.Config.newBuilder().mergeFrom(c1)
                    .setMaxBodySize(c1.getMaxBodySize() >>> 1)
                    .setMaxPacketSize(c1.getMaxPacketSize() >>> 1)
                    .setMaxOutPending(c1.getMaxOutPending() >>> 1)
                    .setMaxOutPendingBytes(c1.getMaxOutPendingBytes() >>> 1)
                    .build();
            DtPacket.Handshake h2 = DtPacket.Handshake.newBuilder().mergeFrom(h1)
                    .setConfig(c2).build();
            packet = DtPacket.Packet.newBuilder().mergeFrom(packet)
                    .setPacketType(PacketType.TYPE_RESP)
                    .setRespCode(resultCode)
                    .setRespMsg("msg")
                    .setBody(h2.toByteString())
                    .build();
            byte[] bs = packet.toByteArray();
            out.writeInt(bs.length);
            out.write(bs);
        }

        private void writePacket(DataOutputStream out, DtPacket.Packet packet) throws Exception {
            packet = DtPacket.Packet.newBuilder().mergeFrom(packet)
                    .setPacketType(PacketType.TYPE_RESP)
                    .setRespCode(resultCode)
                    .setRespMsg("msg")
                    .build();
            byte[] bs = packet.toByteArray();
            if (sleep > 0) {
                Thread.sleep(sleep);
            }
            out.writeInt(bs.length);
            int len = stallResponse && packet.getCommand() == Commands.CMD_PING ? bs.length - 1 : bs.length;
            out.write(bs, 0, len);
        }

        @Override
        public void close() throws Exception {
            if (stop) {
                return;
            }
            stop = true;
            for (Socket s : sockets) {
                DtUtil.close(s);
            }
            DtUtil.close(ss);
            // if no sleep, GitHub action fails: Bind Address already in use (Bind failed)
            Thread.sleep(tick(2));
        }
    }

    @AfterEach
    public void afterTest() {
        TestUtil.stop(client);
        DtUtil.close(server1, server2);
        client = null;
        server1 = null;
        server2 = null;
    }

    @Test
    public void simpleSyncTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.readBufferSize = 2048;
        c.maxOutBytes = c.maxPacketSize;
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        sendSync(5000, client, tick(1000));

        // The last partial batch must free the entire byte budget without more traffic.
        WritePacket next = new SimpleWritePacket(null);
        next.maxPacketSize = c.maxPacketSize;
        assertTrue(client.acquirePermit(next, new DtTime(tick(1), TimeUnit.SECONDS)));
        next.maxPacketSize = 0; // Discard the cached estimate before release.
        client.releasePermit(next);
        assertEquals(0, client.nioStatus.outPendingRequests);
        assertEquals(0, client.nioStatus.outPendingBytes);
    }

    @Test
    public void responseDecodeTimeoutTest() throws Exception {
        server1 = new BioServer(PORT1);
        server1.stallResponse = true;
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        c.cleanInterval = 1;
        c.selectTimeout = 1;
        c.maxOutRequests = 1;
        c.maxOutBytes = 5000;
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(tick(1), TimeUnit.SECONDS));
        Peer peer = client.getPeers().get(0);
        DtChannelImpl channel = peer.dtChannel;
        channel.workerStatus.worker.maxPacketDecodeNanos = TimeUnit.MILLISECONDS.toNanos(tick(10));

        AtomicReference<RefBuffer> partialBody = new AtomicReference<>();
        ByteBufferWritePacket request = new ByteBufferWritePacket(ByteBuffer.allocate(1024));
        request.command = Commands.CMD_PING;
        RpcFuture<RefBuffer> future = new RpcFuture<>();
        client.sendRequest(request, ctx -> new RefBufferDecoderCallback() {
            @Override
            public void doDecode(DecodeContext context, ByteBuffer buffer, int bodyLen, int currentPos) {
                super.doDecode(context, buffer, bodyLen, currentPos);
                partialBody.set(getResult(context));
            }
        }, new DtTime(tick(500), TimeUnit.MILLISECONDS), future);

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> future.get(tick(2), TimeUnit.SECONDS));
        assertInstanceOf(NetTimeoutException.class, ex.getCause());
        assertTrue(ex.getCause().getMessage().startsWith("packet decode timeout:"));
        assertEquals(0, client.nioStatus.outPendingRequests);
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertNotNull(partialBody.get());
        WaitUtil.waitUtil(() -> partialBody.get().isReleased());
        WaitUtil.waitUtil(() -> !channel.getChannel().isOpen());

        server1.stallResponse = false;
        client.connect(peer).get(tick(2), TimeUnit.SECONDS);
        sendSync(1000, client, tick(1000));
    }

    @Test
    public void simpleAsyncTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.readBufferSize = 2048;
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        asyncTest(client, tick(1000), 1, 6000);
    }

    @Test
    public void generalTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.readBufferSize = 2048;
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        generalTest(client, tick(100));
    }

    private static void generalTest(NioClient client, long timeMillis) throws Exception {
        int maxBodySize = 5000;
        DtTime time = new DtTime();
        do {
            sendSync(maxBodySize, client, tick(500));
        } while (time.elapse(TimeUnit.MILLISECONDS) < timeMillis);

        asyncTest(client, timeMillis, Integer.MAX_VALUE, maxBodySize);
    }

    private static void asyncTest(NioClient client, long timeMillis, long maxLoop, int maxBodySize) throws Exception {
        DtTime time = new DtTime();
        CompletableFuture<Integer> successCount = new CompletableFuture<>();
        successCount.complete(0);
        int expectCount = 0;
        int loop = 0;
        do {
            CompletableFuture<Void> f = sendAsync(maxBodySize, client, tick(500));
            successCount = successCount.thenCombine(f, (value, NULL) -> value + 1);
            expectCount++;
            loop++;
        } while (time.elapse(TimeUnit.MILLISECONDS) < timeMillis && loop < maxLoop);
        int v = successCount.get(tick(1), TimeUnit.SECONDS);
        assertTrue(v > 0);
        assertEquals(expectCount, v);
    }

    @Test
    public void multiServerTest() throws Exception {
        server1 = new BioServer(PORT1);
        server2 = new BioServer(PORT2);
        NioClientConfig c = new NioClientConfig();
        c.readBufferSize = 2048;
        c.hostPorts = Arrays.asList(new HostPort("127.0.0.1", PORT1), new HostPort("127.0.0.1", PORT2));
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        generalTest(client, tick(100));
    }

    private static void sendSync(int maxBodySize, NioClient client, long timeoutMillis) {
        sendSync(maxBodySize, client, timeoutMillis, new RefBufferDecoderCallback());
        sendSync(maxBodySize, client, timeoutMillis, new IoFullPackByteBufferDecoderCallback());
    }

    private static void sendSync(int maxBodySize, NioClient client, long timeoutMillis, DecoderCallback<?> decoderCallback) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        byte[] bs = new byte[r.nextInt(maxBodySize)];
        r.nextBytes(bs);
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.wrap(bs));
        wf.command = Commands.CMD_PING;

        ReadPacket<?> rf = client.sendRequest(wf, ctx -> decoderCallback,
                new DtTime(timeoutMillis, TimeUnit.MILLISECONDS));
        assertEquals(wf.seq, rf.seq);
        assertEquals(PacketType.TYPE_RESP, rf.packetType);
        assertEquals(CmdCodes.SUCCESS, rf.respCode);
        assertEquals("msg", rf.msg);
        if (rf.getBody() instanceof RefBuffer) {
            RefBuffer rc = (RefBuffer) rf.getBody();
            assertEquals(ByteBuffer.wrap(bs), rc.getBuffer());
            rc.release();
        } else {
            ByteBuffer buf = (ByteBuffer) rf.getBody();
            assertEquals(ByteBuffer.wrap(bs), buf);
        }
    }

    private static void sendSyncByPeer(int maxBodySize, NioClient client, Peer peer, long timeoutMillis) {
        byte[] bs = new byte[ThreadLocalRandom.current().nextInt(maxBodySize)];
        ThreadLocalRandom.current().nextBytes(bs);
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.wrap(bs));
        wf.command = Commands.CMD_PING;

        ReadPacket<RefBuffer> rf = client.sendRequest(peer, wf,
                ctx -> new RefBufferDecoderCallback(), new DtTime(timeoutMillis, TimeUnit.MILLISECONDS));
        assertEquals(wf.seq, rf.seq);
        assertEquals(PacketType.TYPE_RESP, rf.packetType);
        assertEquals(CmdCodes.SUCCESS, rf.respCode);
        RefBuffer rc = rf.getBody();
        assertEquals(ByteBuffer.wrap(bs), rc.getBuffer());
        rc.release();
    }

    private static CompletableFuture<Void> sendAsync(int maxBodySize, NioClient client, long timeoutMillis) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        byte[] bs = new byte[r.nextInt(maxBodySize)];
        r.nextBytes(bs);
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.wrap(bs));
        wf.command = Commands.CMD_PING;

        RpcFuture<RefBuffer> f = new RpcFuture<>();
        client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(),
                new DtTime(timeoutMillis, TimeUnit.MILLISECONDS), f);
        return f.thenApply(rf -> {
            assertEquals(wf.seq, rf.seq);
            assertEquals(PacketType.TYPE_RESP, rf.packetType);
            assertEquals(CmdCodes.SUCCESS, rf.respCode);
            RefBuffer rc = rf.getBody();
            assertEquals(ByteBuffer.wrap(bs), rc.getBuffer());
            rc.release();
            return null;
        });
    }

    @Test
    public void connectFailTest() {
        NioClientConfig c = new NioClientConfig();
        // a fixed port below the TestPorts range, nothing ever listens on it
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", 8642));
        client = new NioClient(c);
        client.start();
        Assertions.assertThrows(NetException.class, () -> client.waitStart(new DtTime(tick(10), TimeUnit.MILLISECONDS)));
    }

    @Test
    public void reconnectTest1() throws Exception {
        NioClientConfig c = new NioClientConfig();
        HostPort hp1 = new HostPort("127.0.0.1", PORT1);
        HostPort hp2 = new HostPort("127.0.0.1", PORT2);
        c.hostPorts = Arrays.asList(hp1, hp2);
        client = new NioClient(c);

        server1 = new BioServer(PORT1);
        server2 = new BioServer(PORT2);

        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        for (int i = 0; i < 5; i++) {
            sendSync(5000, client, tick(500));
        }
        DtUtil.close(server1);
        Peer p1 = client.getPeers().get(0);
        Peer p2 = client.getPeers().get(1);
        WaitUtil.waitUtil(() -> p1.status.ordinal() < PeerStatus.connected.ordinal());
        int success = 0;
        for (int i = 0; i < 5; i++) {
            try {
                sendSync(5000, client, tick(100));
                success++;
            } catch (Exception e) {
                // ignore
            }
        }
        assertEquals(5, success);

        assertThrows(NetException.class, () -> sendSyncByPeer(5000, client, p1, tick(500)));
        sendSyncByPeer(5000, client, p2, tick(500));

        try {
            client.connect(p1).get(tick(20), TimeUnit.MILLISECONDS);
            fail();
        } catch (TimeoutException | ExecutionException e) {
            // ignore
        }
        server1 = new BioServer(PORT1);
        client.connect(p1).get(tick(20), TimeUnit.MILLISECONDS);
        sendSyncByPeer(5000, client, p1, 500);

        // connect is idempotent
        client.connect(p1).get(tick(20), TimeUnit.MILLISECONDS);

        DtUtil.close(server1, server2);
        server1 = null;
        server2 = null;
        WaitUtil.waitUtil(() -> client.getPeers().stream().allMatch(peer -> peer.dtChannel == null));
        assertThrows(NetException.class, () -> sendSync(5000, client, tick(500)));
    }

    @Test
    public void reconnectTest2() throws Exception {
        NioClientConfig c = new NioClientConfig();
        HostPort hp1 = new HostPort("127.0.0.1", PORT1);
        c.hostPorts = List.of(hp1);
        client = new NioClient(c);

        server1 = new BioServer(PORT1);

        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));

        DtUtil.close(server1);

        Peer p1 = client.getPeers().get(0);

        assertThrows(NetException.class, () -> sendSyncByPeer(5000, client, p1, tick(500)));

        server1 = new BioServer(PORT1);

        // auto connect by rpc request
        sendSyncByPeer(5000, client, p1, 500);
    }

    @Test
    public void reconnectTest3() throws Exception {
        NioClientConfig c = new NioClientConfig();
        HostPort hp1 = new HostPort("127.0.0.1", PORT1);
        c.hostPorts = List.of(hp1);
        c.connectRetryIntervals = new int[1];
        client = new NioClient(c);

        server1 = new BioServer(PORT1);

        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));

        DtUtil.close(server1);
        Peer p1 = client.getPeers().get(0);
        WaitUtil.waitUtil(() -> p1.status.ordinal() < PeerStatus.connected.ordinal());
        WaitUtil.waitUtil(() -> client.worker.workerStatus.retryConnect > 0);
        WaitUtil.waitUtil(() -> p1.connectRetryCount > 1);


        server1 = new BioServer(PORT1);
        WaitUtil.waitUtil(() -> p1.status == PeerStatus.connected);
        assertEquals(0, client.worker.workerStatus.retryConnect);
    }

    @Test
    public void peerManageTest() throws Exception {
        NioClientConfig c = new NioClientConfig();
        HostPort hp1 = new HostPort("127.0.0.1", PORT1);
        HostPort hp2 = new HostPort("127.0.0.1", PORT2);
        c.hostPorts = new ArrayList<>();
        client = new NioClient(c);

        server1 = new BioServer(PORT1);
        server2 = new BioServer(PORT2);

        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        Peer p1 = client.addPeer(hp1).get();
        Peer p2 = client.addPeer(hp2).get();
        assertSame(p1, client.addPeer(hp1).get());
        client.connect(p1).get();
        client.connect(p2).get();
        // connect is idempotent
        client.connect(p1).get();
        client.connect(p2).get();
        assertEquals(2, client.getPeers().size());

        sendSync(5000, client, tick(500));

        client.disconnect(p1).get();
        assertNull(p1.dtChannel);
        assertEquals(2, client.getPeers().size());
        sendSync(5000, client, tick(100));

        client.connect(p1).get();
        assertNotNull(p1.dtChannel);
        assertEquals(2, client.getPeers().size());
        sendSyncByPeer(5000, client, p1, tick(500));

        client.disconnect(p1).get();
        client.disconnect(p1).get();
        client.removePeer(p1).get();
        client.removePeer(p1).get(); //idempotent

        try {
            client.connect(p1).get();
        } catch (ExecutionException e) {
            assertEquals(NetException.class, e.getCause().getClass());
            assertEquals("peer is removed", e.getCause().getMessage());
        }

        assertEquals(1, client.getPeers().size());
        sendSync(5000, client, tick(100));
        assertThrows(NetException.class, () -> sendSyncByPeer(5000, client, p1, tick(500)));
        sendSyncByPeer(5000, client, p2, tick(500));

        client.removePeer(p2.endPoint).get();

    }

    @Test
    public void clientSemaphoreTimeoutTest() throws Exception {

        server1 = new BioServer(PORT1);
        server1.sleep = tick(30);
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        c.cleanInterval = 1;
        c.selectTimeout = 1;
        c.maxOutRequests = 1;
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        CompletableFuture<Void> f1 = sendAsync(5000, client, tick(1000));
        CompletableFuture<Void> f2 = sendAsync(5000, client, tick(15));
        CompletableFuture<Void> f3 = sendAsync(5000, client, tick(1000));
        f1.get(tick(1), TimeUnit.SECONDS);
        try {
            f2.get(tick(1), TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            assertEquals(NetTimeoutException.class, e.getCause().getClass());
        }
        f3.get(tick(1), TimeUnit.SECONDS);

    }

    @Test
    public void clientStatusTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.bizThreads = 0;
        assertThrows(IllegalArgumentException.class, () -> new NioClient(c));
        c.bizThreads = 1;
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        client.stop(new DtTime(1, TimeUnit.SECONDS));
        assertEquals(AbstractLifeCircle.STATUS_STOPPED, client.getStatus());

        assertThrows(NetException.class, () -> sendSync(5000, client, tick(1000)));

        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        sendSync(5000, client, tick(1000));

        TestUtil.stop(client);

        assertFalse(client.runInIoThread(() -> fail("rejected task ran")));
        assertThrows(NetException.class, () -> sendSync(5000, client, tick(1000)));

        try {
            client.start();
            fail();
        } catch (IllegalStateException e) {
            // ignore
        }
    }

    @Test
    public void errorCodeTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        server1.resultCode = 100;
        try {
            sendSync(5000, client, tick(1000));
            fail();
        } catch (Exception e) {
            NetCodeException e2 = (NetCodeException) DtUtil.rootCause(e);
            assertEquals(100, e2.getCode());
        }
    }

    @Test
    public void closeTest1() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        c.cleanInterval = 0;
        c.selectTimeout = 1;
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        server1.sleep = tick(40);
        CompletableFuture<Void> f = sendAsync(3000, client, tick(1000));
        client.stop(new DtTime(3, TimeUnit.SECONDS));
        f.get(tick(1), TimeUnit.SECONDS);
    }

    @Test
    public void closeTest2() throws Exception {
        closeTest2Impl(0);
        closeTest2Impl(10);
    }

    private void closeTest2Impl(int closeTimeout) throws Exception {
        BioServer server = null;
        NioClient client = null;
        try {
            server = new BioServer(PORT1);
            NioClientConfig c = new NioClientConfig();
            c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
            c.cleanInterval = 0;
            c.selectTimeout = 1;
            client = new NioClient(c);
            client.start();
            client.waitStart(new DtTime(1, TimeUnit.SECONDS));
            server.sleep = tick(40);
            CompletableFuture<Void> f = sendAsync(3000, client, tick(1000));
            // close timeout less than server process time
            client.stop(new DtTime(tick(closeTimeout), TimeUnit.MILLISECONDS));
            try {
                f.get(tick(1), TimeUnit.SECONDS);
                fail();
            } catch (ExecutionException e) {
                assertEquals(NetException.class, e.getCause().getClass());
                String msg = e.getCause().getMessage();
                assertTrue(msg.contains("channel closed, cancel request still in IoChannelQueue") ||
                        msg.contains("NioWorker closed"), msg);
            }
        } finally {
            TestUtil.stop(client);
            DtUtil.close(server);
        }
    }

    @Test
    public void stopWakesConnectAndPermitWaiters() throws Exception {
        NioClientConfig c = new NioClientConfig();
        c.maxOutBytes = 1; // No request can get a permit, so no release can wake the waiter.
        client = new NioClient(c);
        client.start();
        DtTime timeout = new DtTime(tick(5000), TimeUnit.MILLISECONDS);
        FutureTask<Void> connect = new FutureTask<>(() -> client.waitConnect(1, timeout), null);
        FutureTask<Boolean> permit = new FutureTask<>(() -> client.acquirePermit(new SimpleWritePacket(null), timeout));
        Thread t1 = new Thread(connect);
        Thread t2 = new Thread(permit);
        t1.start();
        t2.start();
        WaitUtil.waitUtil(() -> t1.getState() == Thread.State.TIMED_WAITING
                && t2.getState() == Thread.State.TIMED_WAITING, tick(500));
        client.stop(new DtTime(tick(500), TimeUnit.MILLISECONDS));
        for (FutureTask<?> f : List.of(connect, permit)) {
            ExecutionException e = assertThrows(ExecutionException.class, () -> f.get(tick(500), TimeUnit.MILLISECONDS));
            assertEquals(NetException.class, e.getCause().getClass());
        }
    }

    @Test
    public void failOrderTest() throws Exception {
        server1 = new BioServer(PORT1);
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        c.cleanInterval = 0;
        c.selectTimeout = 1;
        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        server1.sleep = tick(300);

        byte[] bs = new byte[1];

        AtomicInteger expectFinishIndex = new AtomicInteger(0);
        AtomicReference<Throwable> fail = new AtomicReference<>();
        int loop = 40;
        CountDownLatch cl = new CountDownLatch(loop);
        for (int i = 0; i < loop; i++) {
            ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.wrap(bs));
            wf.command = Commands.CMD_PING;
            int index = i;
            client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(),
                    new DtTime(100, TimeUnit.SECONDS), (result, ex) -> {
                        if (ex == null) {
                            fail.compareAndSet(null, new Exception("not fail"));
                            cl.countDown();
                        } else {
                            int expectIndex = expectFinishIndex.getAndIncrement();
                            if (expectIndex != index) {
                                fail.compareAndSet(null, new Exception("fail order " + index + "," + expectIndex
                                        + ", msg=" + ex.getMessage()));
                            }
                            cl.countDown();
                        }
                    });
        }

        client.stop(new DtTime(1, TimeUnit.NANOSECONDS));
        client = null;
        assertTrue(cl.await(5, TimeUnit.SECONDS));
        assertNull(fail.get());
    }

    @Test
    public void badDecoderTest() throws Exception {
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        server1 = new BioServer(PORT1);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));

        sendSync(5000, client, tick(1000));

        {
            // decoder fail in io thread
            ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(1));
            wf.command = Commands.CMD_PING;
            DecoderCallback<Object> decoderCallback = new DecoderCallback<Object>() {

                @Override
                public void doDecode(DecodeContext context, ByteBuffer buffer, int bodyLen, int currentPos) {
                    throw new MockRuntimeException();
                }

                @Override
                public Object getResult(DecodeContext context) {
                    return null;
                }
            };
            RpcFuture<Object> f = new RpcFuture<>();
            client.sendRequest(wf, ctx -> decoderCallback, new DtTime(tick(1), TimeUnit.SECONDS), f);

            try {
                f.get(tick(5), TimeUnit.SECONDS);
                fail();
            } catch (ExecutionException e) {
                assertEquals(MockRuntimeException.class, e.getCause().getClass());
            }
        }

        assertEquals(PeerStatus.connected, client.getPeers().get(0).status);
        sendSync(5000, client, tick(1000));
    }

    @Test
    public void badEncoderTest() throws Exception {
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        client = new NioClient(c);
        server1 = new BioServer(PORT1);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));

        sendSync(5000, client, tick(1000));

        {
            // encode fail in io thread
            WritePacket wf = new WritePacket() {
                @Override
                protected int calcActualBodySize() {
                    throw new MockRuntimeException();
                }

                @Override
                protected boolean encodeBody(EncodeContext context, ByteBuffer dest) {
                    return true;
                }
            };
            wf.command = Commands.CMD_PING;
            RpcFuture<byte[]> f = new RpcFuture<>();
            client.sendRequest(wf, ctx -> new BytesDecoderCallback(), new DtTime(tick(1), TimeUnit.SECONDS), f);

            try {
                f.get(tick(5), TimeUnit.SECONDS);
                fail();
            } catch (ExecutionException e) {
                assertEquals(MockRuntimeException.class, DtUtil.rootCause(e).getClass());
            }
        }

        // not affect the following requests
        for (int i = 0; i < 10; i++) {
            sendSync(5000, client, tick(1000));
        }

        {
            // encode fail in io thread
            WritePacket wf = new WritePacket() {
                @Override
                protected int calcActualBodySize() {
                    return 1;
                }

                @Override
                protected boolean encodeBody(EncodeContext context, ByteBuffer dest) {
                    throw new MockRuntimeException();
                }
            };
            wf.command = Commands.CMD_PING;
            RpcFuture<byte[]> f = new RpcFuture<>();
            client.sendRequest(wf, ctx -> new BytesDecoderCallback(), new DtTime(tick(1), TimeUnit.SECONDS), f);

            try {
                f.get(tick(5), TimeUnit.SECONDS);
                fail();
            } catch (ExecutionException e) {
                assertInstanceOf(MockRuntimeException.class, DtUtil.rootCause(e));
                assertTrue(wf.cleaned);
                assertEquals(0, wf.permitBytes);
            }
        }

        // not affect the following requests
        for (int i = 0; i < 10; i++) {
            sendSyncByPeer(5000, client, client.getPeers().get(0), tick(1000));
        }
    }

    @Test
    public void largePacketTest() throws Exception {
        NioClientConfig c = new NioClientConfig();
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));
        c.maxPacketSize = 100 + 128 * 1024;
        c.maxBodySize = 100;
        client = new NioClient(c);
        server1 = new BioServer(PORT1);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));

        Peer peer = client.getPeers().get(0);

        ByteBuffer buf = ByteBuffer.allocate(101 + 128 * 1024);
        try {
            ByteBufferWritePacket f = new ByteBufferWritePacket(buf);
            f.command = Commands.CMD_PING;
            client.sendRequest(peer, f, ctx -> new BytesDecoderCallback(), new DtTime(1, TimeUnit.SECONDS));
            fail();
        } catch (Exception e) {
            assertEquals(NetException.class, DtUtil.rootCause(e).getClass());
            assertEquals("estimateSize overflow", DtUtil.rootCause(e).getMessage());
        }

        buf.limit(101);
        try {
            ByteBufferWritePacket f = new ByteBufferWritePacket(buf);
            f.command = Commands.CMD_PING;
            client.sendRequest(peer, f, ctx -> new BytesDecoderCallback(), new DtTime(1, TimeUnit.SECONDS));
            fail();
        } catch (Exception e) {
            assertEquals(NetException.class, DtUtil.rootCause(e).getClass());
            assertTrue(DtUtil.rootCause(e).getMessage().contains("exceeds max body size"));
        }

        sendSyncByPeer(100, client, peer, tick(1000));
    }

    @Test
    public void handshakeTest() throws Exception {
        server1 = new BioServer(PORT1, true);
        NioClientConfig c = new NioClientConfig();
        c.readBufferSize = 2048;
        c.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT1));

        int maxPacketSize = c.maxPacketSize;
        int maxBodySize = c.maxBodySize;
        int maxOutRequests = c.maxOutRequests;
        long maxOutBytes = c.maxOutBytes;

        client = new NioClient(c);
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
        DtUtil.JDK_OPS.fullFence();
        Assertions.assertEquals(maxPacketSize >>> 1, c.maxPacketSize);
        Assertions.assertEquals(maxBodySize >>> 1, c.maxBodySize);
        Assertions.assertEquals(maxOutRequests >>> 1, c.maxOutRequests);
        Assertions.assertEquals(maxOutBytes >>> 1, c.maxOutBytes);
    }
}
