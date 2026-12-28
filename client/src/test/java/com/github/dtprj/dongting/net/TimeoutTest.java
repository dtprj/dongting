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
import com.github.dtprj.dongting.codec.CodecTestUtil;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.RefBufferDecoderCallback;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.java8.Java8NioStatus;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class TimeoutTest {

    private static final int CMD = 2000;
    private static final int PORT = TestPorts.getPort();

    private NioServer server;
    private NioClient client;
    private final AtomicInteger runCount = new AtomicInteger();

    private void setup(Runnable register) {
        NioServerConfig serverConfig = new NioServerConfig();
        serverConfig.port = PORT;
        server = new NioServer(serverConfig);
        if (register != null) {
            register.run();
        }

        NioClientConfig clientConfig = new NioClientConfig();
        clientConfig.selectTimeout = tick(10_000);
        clientConfig.cleanInterval = tick(10_000);
        clientConfig.maxOutRequests = 1;
        clientConfig.maxOutBytes = 5000;
        clientConfig.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT));
        client = new NioClient(clientConfig);

        server.start();
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
    }

    @AfterEach
    public void shutdown() {
        TestUtil.stop(client, server);
    }

    private CompletableFuture<?> send(DtTime timeout) {
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(1));
        wf.command = CMD;
        RpcFuture<RefBuffer> f = new RpcFuture<>();
        client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(), timeout, f);
        return f;
    }

    private void registerDelayPingProcessor(CountDownLatch latch1, CountDownLatch latch2) {
        server.register(CMD, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext reqContext) {
                if (latch1 != null) {
                    latch1.countDown();
                }
                if (latch2 != null) {
                    try {
                        latch2.await();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
                runCount.incrementAndGet();
                return super.process(packet, reqContext);
            }
        });
    }

    @Test
    public void acquireTimeoutTest1() throws Exception {
        CountDownLatch latch2 = new CountDownLatch(1);
        setup(() -> registerDelayPingProcessor(null, latch2));
        CompletableFuture<?> f1 = send(new DtTime(1, TimeUnit.SECONDS));
        try {
            CompletableFuture<?> f2 = send(new DtTime(1, TimeUnit.NANOSECONDS));
            f2.get(5, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertEquals(NetTimeoutException.class, e.getCause().getClass());
            assertTrue(e.getCause().getMessage().contains("too many pending requests"));
        }
        latch2.countDown();
        f1.get(5, TimeUnit.SECONDS);
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);
        //ensure connection status is correct after timeout
        NioServerClientTest.invoke(client);
    }

    @Test
    public void acquireFailFastInIoThreadTest() throws Exception {
        CountDownLatch latch1 = new CountDownLatch(1);
        CountDownLatch latch2 = new CountDownLatch(1);
        setup(() -> registerDelayPingProcessor(latch1, latch2));
        // req1 occupies the only permit, server holds the response
        CompletableFuture<?> f1 = send(new DtTime(1, TimeUnit.SECONDS));
        latch1.await();

        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(1));
        wf.command = CMD;
        CompletableFuture<Boolean> acquireResult = new CompletableFuture<>();
        assertTrue(client.runInIoThread(() -> {
            try {
                acquireResult.complete(client.acquirePermit(wf, new DtTime(5, TimeUnit.SECONDS)));
            } catch (Throwable e) {
                acquireResult.completeExceptionally(e);
            }
        }));
        try {
            acquireResult.get(5, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertEquals(NetPermitException.class, e.getCause().getClass());
            assertTrue(e.getCause().getMessage().contains("too many pending requests"));
        }

        latch2.countDown();
        f1.get(5, TimeUnit.SECONDS);
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);
        //ensure connection status is correct
        NioServerClientTest.invoke(client);
    }

    @Test
    public void acquireTimeoutTest2() throws Exception {
        setup(() -> registerDelayPingProcessor(null, null));
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(6000));
        wf.command = CMD;
        NetTimeoutException ex = assertThrows(NetTimeoutException.class, () ->
                client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(), new DtTime(1, TimeUnit.NANOSECONDS)));
        assertInstanceOf(NetTimeoutException.class, ex.getCause());
        assertTrue(ex.isLocal());
        assertTrue(ex.getMessage().contains("too many pending bytes"));
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);
        //ensure connection status is correct after timeout
        NioServerClientTest.invoke(client);
    }

    @Test
    public void sharedTimeoutTest() {
        NetTimeoutBeforeSendException original = new NetTimeoutBeforeSendException("wait connect timeout");
        CompletableFuture<?> f = CompletableFuture.failedFuture(original);
        DtTime deadline = new DtTime();
        NetTimeoutException first = assertThrows(NetTimeoutBeforeSendException.class,
                () -> RpcFuture.waitForRpc(f, deadline));
        NetTimeoutException second = assertThrows(NetTimeoutBeforeSendException.class,
                () -> RpcFuture.waitForRpc(f, deadline));
        assertNotSame(first, second);
        assertSame(original, first.getCause());
        assertSame(original, second.getCause());
        assertEquals(0, original.getSuppressed().length);
    }

    @Test
    public void dropBeforeRequestSendTest() throws Exception {
        setup(() -> registerDelayPingProcessor(null, null));
        for (int i = 0; i < 3; i++) {
            try {
                DtTime deadline = new DtTime(System.nanoTime() - Duration.ofSeconds(1).toNanos(), 1, TimeUnit.NANOSECONDS);
                CompletableFuture<?> f1 = send(deadline);
                f1.get(5, TimeUnit.SECONDS);
                fail();
            } catch (ExecutionException e) {
                assertInstanceOf(NetTimeoutBeforeSendException.class, e.getCause());
                assertTrue(e.getCause().getMessage().contains("timeout before send"), e.getCause().getMessage());
            }
        }
        assertEquals(0, BugLog.getCount());
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);
        //ensure connection status is correct after timeout
        NioServerClientTest.invoke(client);
    }

    @ParameterizedTest
    @ValueSource(longs = {Long.MAX_VALUE, -1})
    public void pendingTimeoutOrderTest(long startNanos) throws Exception {
        Timestamp ts = new Timestamp(startNanos, 0);
        DecodeContext ctx = CodecTestUtil.createContext();
        WorkerStatus ws = new WorkerStatus(null, null, ctx.buffers, ts);
        try (SocketChannel sc = SocketChannel.open()) {
            sc.bind(new InetSocketAddress(0));
            DtChannelImpl dtc = new DtChannelImpl(new Java8NioStatus(), ws, new NioClientConfig(), null, sc, 0, ctx);
            List<Integer> order = new ArrayList<>();
            addPending(dtc, 1, 60, order);
            addPending(dtc, 2, 20, order);
            addPending(dtc, 3, 20, order);
            addPending(dtc, 4, 75, order);
            addPending(dtc, 5, 120, order);
            assertEquals(1, ws.nextTimeoutNanos - ts.nanoTime);

            ts.nanoTime += TimeUnit.MILLISECONDS.toNanos(20);
            addPending(dtc, 6, 20, order); // same timeout as 2 and 3, but in the next bucket
            ts.nanoTime += TimeUnit.MILLISECONDS.toNanos(60);
            ws.cleanPendingReqByTimeout(ts.nanoTime);
            assertEquals(2, ws.pendingReqSize()); // seq 4 is past its deadline but its bucket is still open
            assertNotNull(ws.removePendingReq(0, 5));

            addPending(dtc, 7, -40, order); // deadline in a bucket already cleaned
            ts.nanoTime = ws.nextTimeoutNanos;
            ws.cleanPendingReqByTimeout(ts.nanoTime);
            assertEquals(0, ws.pendingReqSize());

            dtc.subQueue.cleanChannelQueue(null); // release callbacks deferred by the unwritten requests
            assertEquals(List.of(2, 3, 1, 6, 4, 7), order);
        }
    }

    private void addPending(DtChannelImpl dtc, int seq, int millis, List<Integer> order) {
        WritePacket packet = new EmptyBodyReqPacket(CMD);
        packet.seq = seq;
        DtTime timeout = new DtTime(dtc.workerStatus.ts, millis, TimeUnit.MILLISECONDS);
        dtc.workerStatus.addPendingReq(new PacketInfoReq(null, null, dtc, packet, timeout,
                (resp, ex) -> order.add(seq), null, false));
    }

    @Test
    public void processTimeoutTest() throws Exception {
        int oldCount = runCount.get();
        CountDownLatch latch1 = new CountDownLatch(1);
        CountDownLatch latch2 = new CountDownLatch(1);
        setup(() -> registerDelayPingProcessor(latch1, latch2));
        try {
            DtTime dtTime = new DtTime(tick(10), TimeUnit.MILLISECONDS);
            CompletableFuture<?> f = send(dtTime);
            assertTrue(latch1.await(tick(1), TimeUnit.SECONDS), "server did not receive request");
            f.get(5, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertEquals(NetTimeoutException.class, e.getCause().getClass());
            assertTrue(e.getCause().getMessage().contains("request is timeout: "), e.getCause().getMessage());
        } finally {
            latch2.countDown();
        }

        // need more check server side status
        WaitUtil.waitUtil(() -> runCount.get() == oldCount + 1);

        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);

        //ensure connection status is correct after timeout
        NioServerClientTest.invoke(client);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void serverTimeoutBeforeProcessTest(boolean runProcessInIoThread) throws Exception {
        CountDownLatch latch1 = new CountDownLatch(1);
        CountDownLatch latch2 = new CountDownLatch(1);
        AtomicInteger processCount = new AtomicInteger();
        ReqProcessor<ByteBuffer> p = new ReqProcessor<>() {
            @Override
            public WritePacket process(ReadPacket<ByteBuffer> packet, ReqContext reqContext) {
                ByteBufferWritePacket resp = new ByteBufferWritePacket(packet.getBody());
                resp.respCode = CmdCodes.SUCCESS;
                processCount.incrementAndGet();
                return resp;
            }

            @Override
            public DecoderCallback<ByteBuffer> createDecoderCallback(int command, DecodeContext context) {
                return new IoFullPackByteBufferDecoderCallback() {
                    @Override
                    public void decode(ByteBuffer buffer) {
                        latch1.countDown();
                        try {
                            latch2.await();
                            server.workers[0].workerStatus.ts.refresh();
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                        super.decode(buffer);
                    }
                };
            }
        };

        Runnable reg = runProcessInIoThread ? () -> server.register(CMD, p, null) : () -> server.register(CMD, p);
        setup(reg);

        try {
            DtTime dtTime = new DtTime(tick(10), TimeUnit.MILLISECONDS);
            CompletableFuture<?> f = send(dtTime);
            assertTrue(latch1.await(tick(1), TimeUnit.SECONDS), "server did not receive request");
            f.get(5, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertEquals(NetTimeoutException.class, e.getCause().getClass());
            assertTrue(e.getCause().getMessage().contains("request is timeout: "), e.getCause().getMessage());
        } finally {
            latch2.countDown();
        }
        assertEquals(0, client.nioStatus.outPendingBytes);
        assertEquals(0, client.nioStatus.outPendingRequests);

        //ensure connection status is correct after timeout
        NioServerClientTest.invoke(client);

    }
}
