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
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.PbException;
import com.github.dtprj.dongting.codec.RefBufferDecoderCallback;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class CloseTest {
    private static final int CMD = 2000;
    private static final int PORT = TestPorts.getPort();
    private static final int OTHER_PORT = TestPorts.getPort(1);
    // body must exceed MAX_BUFFER_SIZE so the client is still in the middle of it when channel closes
    private static final int BROKEN_RESP_BODY_SIZE = IoChannelQueue.MAX_BUFFER_SIZE * 2;
    private static final int BROKEN_RESP_ENCODE_FAIL_SIZE = IoChannelQueue.MAX_BUFFER_SIZE * 3 / 2;

    private NioServer server;
    private NioClient client;
    private volatile boolean received;

    private void setup(Runnable register, int cleanInterval) {
        received = false;
        NioServerConfig serverConfig = new NioServerConfig();
        serverConfig.port = PORT;
        server = new NioServer(serverConfig);
        register.run();

        NioClientConfig clientConfig = new NioClientConfig();
        clientConfig.cleanInterval = cleanInterval;
        clientConfig.maxOutRequests = 1;
        clientConfig.maxOutBytes = 5000;
        clientConfig.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", PORT));
        client = new NioClient(clientConfig);

        server.start();
        client.start();
        client.waitStart(new DtTime(1, TimeUnit.SECONDS));
    }

    private void registerDelayPingProcessor(int sleepTime) {
        server.register(CMD, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext reqContext) {
                received = true;
                try {
                    Thread.sleep(sleepTime);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                return super.process(packet, reqContext);
            }
        });
    }

    @AfterEach
    public void shutdown() {
        TestUtil.stop(client, server);
    }

    @Test
    public void testCleanWhenClose() throws Exception {
        setup(() -> registerDelayPingProcessor(Tick.tick(30)), 1000000);

        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(1));
        wf.command = CMD;
        RpcFuture<RefBuffer> f = new RpcFuture<>();
        client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(), new DtTime(10, TimeUnit.SECONDS), f);

        WaitUtil.waitUtil(() -> received);

        Peer p = client.getPeers().get(0);
        client.disconnect(p).get(10, TimeUnit.SECONDS);
        assertEquals(0, client.worker.workerStatus.pendingReqSize());
        try {
            f.get(10, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getMessage().contains("channel closed, cancel pending request in NioWorker"), e.getMessage());
        } catch (Exception e) {
            fail();
        }
    }

    @Test
    public void testCleanWaitingConnectListReentry() throws Exception {
        setup(() -> { }, 1000000);
        Peer peer = client.getPeers().get(0);
        client.disconnect(peer).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> removeFuture = new CompletableFuture<>();
        CompletableFuture<Boolean> secondResult = new CompletableFuture<>();
        int[] failCount = {0};
        boolean[] inCallback = {false};
        ByteBufferWritePacket wf1 = new ByteBufferWritePacket(null);
        ByteBufferWritePacket wf2 = new ByteBufferWritePacket(null);
        runInIoThread(() -> {
            wf1.packetType = PacketType.TYPE_REQ;
            PacketInfoReq r1 = new PacketInfoReq(client, peer, null, wf1, new DtTime(0, TimeUnit.SECONDS),
                    (resp, ex) -> {
                        failCount[0]++;
                        inCallback[0] = true;
                        client.removePeer(peer).whenComplete((v, e) -> {
                            if (e != null) {
                                removeFuture.completeExceptionally(e);
                            } else {
                                removeFuture.complete(v);
                            }
                        });
                        inCallback[0] = false;
                    }, null, false);
            wf2.packetType = PacketType.TYPE_REQ;
            PacketInfoReq r2 = new PacketInfoReq(client, peer, null, wf2, new DtTime(10, TimeUnit.SECONDS),
                    (resp, ex) -> {
                        failCount[0]++;
                        secondResult.complete(!inCallback[0] && wf2.cleaned && ex != null);
                    }, null, false);
            peer.addToWaitConnectList(r1);
            peer.addToWaitConnectList(r2);
            peer.cleanWaitingConnectList(wd -> wd == r1 ? new NetTimeoutException("test") : null);
            r1.callFail(new NetException("duplicate completion"));
            assertEquals(0, failCount[0]);
            assertTrue(wf1.cleaned);
            assertFalse(wf2.cleaned);
        });
        removeFuture.get(10, TimeUnit.SECONDS);
        assertTrue(secondResult.get(10, TimeUnit.SECONDS));
        runInIoThread(() -> {
            assertEquals(2, failCount[0]);
            assertEquals(PeerStatus.removed, peer.status);
            assertNull(peer.dtChannel);
        });
    }

    @Test
    public void testCloseDuringEnqueueAfterConnect() throws Exception {
        setup(() -> { }, 1000000);
        Peer peer = client.getPeers().get(0);
        DtChannelImpl dtc = peer.dtChannel;
        ByteBufferWritePacket first = new ByteBufferWritePacket(null);
        ByteBufferWritePacket second = new ByteBufferWritePacket(null);
        RpcFuture<Void> firstResult = new RpcFuture<>();
        RpcFuture<Void> secondResult = new RpcFuture<>();
        runInIoThread(() -> {
            peer.shouldAutoReconnect = false;
            first.packetType = PacketType.TYPE_REQ;
            second.packetType = PacketType.TYPE_REQ;
            peer.addToWaitConnectList(new PacketInfoReq(client, peer, null, first, new DtTime(10, TimeUnit.SECONDS),
                    firstResult, null, false));
            peer.addToWaitConnectList(new PacketInfoReq(client, peer, null, second, new DtTime(10, TimeUnit.SECONDS),
                    secondResult, null, false));
            DtUtil.close(dtc.getChannel());
            peer.enqueueAfterConnect(dtc);
            assertTrue(first.cleaned && second.cleaned);
            assertNull(peer.dtChannel);
            assertEquals(0, client.worker.workerStatus.packetsToWrite);
            assertFalse(firstResult.isDone());
            assertFalse(secondResult.isDone());
        });
        assertInstanceOf(NetException.class,
                assertThrows(ExecutionException.class, () -> firstResult.get(10, TimeUnit.SECONDS)).getCause());
        assertInstanceOf(NetException.class,
                assertThrows(ExecutionException.class, () -> secondResult.get(10, TimeUnit.SECONDS)).getCause());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRejectedCallbackDuringShutdown(boolean crossWorker) throws Exception {
        setup(() -> { }, 1000000);
        Peer peer = client.getPeers().get(0);
        client.disconnect(peer).get(10, TimeUnit.SECONDS);
        NioWorker callbackWorker = crossWorker ? server.workers[0] : client.worker;
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        ByteBufferWritePacket waiting = new ByteBufferWritePacket(null);
        waiting.command = Commands.CMD_PING;
        waiting.packetType = PacketType.TYPE_REQ;
        DtTime timeout = new DtTime(10, TimeUnit.SECONDS);
        assertTrue(client.acquirePermit(waiting, timeout));
        runInIoThread(() -> peer.addToWaitConnectList(new PacketInfoReq(client, peer, null, waiting, timeout,
                (resp, ex) -> {
                    Runnable task = () -> {
                        ByteBufferWritePacket next = new ByteBufferWritePacket(null);
                        next.command = Commands.CMD_PING;
                        CompletableFuture<Void> rejected = client.sendOneWay(next, timeout);
                        boolean inline = rejected.isDone();
                        rejected.whenComplete((v, e) -> result.complete(!inline && ex instanceof NetException
                                && e instanceof NetException && waiting.cleaned && next.cleaned
                                && Thread.currentThread() == callbackWorker.thread));
                    };
                    boolean accepted = crossWorker ? callbackWorker.doInIoThread(task) : client.runInIoThread(task);
                    if (!accepted) {
                        result.complete(false);
                    }
                }, null, true)));
        client.stop(new DtTime(Tick.tick(1), TimeUnit.SECONDS));
        assertTrue(result.get(10, TimeUnit.SECONDS));
        assertEquals(0, client.nioStatus.outPendingRequests);
        assertEquals(0, client.nioStatus.outPendingBytes);
    }

    @Test
    public void testCleanWhenCloseDuringRespDecode() throws Exception {
        setup(() -> server.register(CMD, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext reqContext) {
                BrokenRespPacket resp = new BrokenRespPacket();
                resp.respCode = CmdCodes.SUCCESS;
                return resp;
            }
        }), 100);
        DtChannelImpl oldChannel = client.getPeers().get(0).dtChannel;

        RpcFuture<RefBuffer> f = new RpcFuture<>();
        ByteBufferWritePacket wf = new ByteBufferWritePacket(ByteBuffer.allocate(1));
        wf.command = CMD;
        client.sendRequest(wf, ctx -> new RefBufferDecoderCallback(), new DtTime(10, TimeUnit.SECONDS), f);
        try {
            f.get(10, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertEquals(NetException.class, e.getCause().getClass());
            assertEquals("channel close", e.getCause().getMessage());
        }
        // The permit is released before completing the future.
        assertEquals(0, client.nioStatus.outPendingRequests);
        assertEquals(0, client.nioStatus.outPendingBytes);

        Peer p = client.getPeers().get(0);
        WaitUtil.waitUtil(() -> p.status == PeerStatus.connected && p.dtChannel != null && p.dtChannel != oldChannel);
        NioServerClientTest.invoke(client);
    }

    private void runInIoThread(Runnable task) throws Exception {
        CompletableFuture.runAsync(task, r -> assertTrue(client.runInIoThread(r))).get(Tick.tick(1), TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCloseFromReadCallback(boolean decodeFail) throws Exception {
        setup(() -> { }, 1000000);
        CompletableFuture<Boolean> deferred = new CompletableFuture<>();
        DtChannelImpl dtc = client.getPeers().get(0).dtChannel;
        WritePacket req = new EmptyBodyReqPacket(Commands.CMD_PING);
        req.packetType = PacketType.TYPE_REQ;
        DtTime timeout = new DtTime(10, TimeUnit.SECONDS);
        assertTrue(client.acquirePermit(req, timeout));
        runInIoThread(() -> {
            dtc.peer.shouldAutoReconnect = false;
            PacketInfoReq pi = new PacketInfoReq(client, null, dtc, req, timeout,
                    (resp, ex) -> {
                        boolean ready = !dtc.encodingOrDecoding && !dtc.isClosed() && req.permitBytes == 0;
                        client.worker.close(dtc);
                        if (resp != null) {
                            resp.clean();
                        }
                        deferred.complete(ready && (decodeFail == (ex != null)));
                    }, ctx -> new RefBufferDecoderCallback() {
                        @Override
                        public void doDecode(DecodeContext context, ByteBuffer buffer, int bodyLen, int currentPos) {
                            if (decodeFail) {
                                throw new NetException("mock decode failure");
                            }
                            super.doDecode(context, buffer, bodyLen, currentPos);
                        }
                    }, true);
            dtc.subQueue.enqueue(pi);
            assertTrue(dtc.subQueue.prepareWriteBuffer(dtc.workerStatus.ts));
            assertTrue(req.cleaned);
            // Inject the response after encoding but before the worker writes the batch.
            ByteBufferWritePacket resp = new ByteBufferWritePacket(ByteBuffer.allocate(1));
            resp.packetType = PacketType.TYPE_RESP;
            resp.command = req.command;
            resp.seq = req.seq;
            ByteBuffer buf = ByteBuffer.allocate(resp.actualSize());
            assertTrue(resp.encode(new EncodeContext(dtc.workerStatus.buffers), buf));
            buf.flip();
            dtc.afterRead(true, buf);
            assertFalse(dtc.encodingOrDecoding);
            assertNull(dtc.getPacket());
            assertEquals(0, dtc.workerStatus.pendingReqSize());
            assertTrue(req.permitBytes > 0);
            assertFalse(deferred.isDone());
        });
        assertTrue(deferred.get(10, TimeUnit.SECONDS));
        runInIoThread(() -> {
            assertTrue(dtc.isClosed());
            assertNull(dtc.peer.dtChannel);
            assertFalse(dtc.getChannel().isOpen());
            assertEquals(0, dtc.workerStatus.pendingReqSize());
        });
    }

    @Test
    public void testHeaderParseFailCausePropagatedToPendingReq() throws Exception {
        setup(() -> { }, 1000000);
        DtChannelImpl dtc = client.getPeers().get(0).dtChannel;
        CompletableFuture<Throwable> result = new CompletableFuture<>();
        Throwable[] thrown = new Throwable[1];
        runInIoThread(() -> {
            dtc.peer.shouldAutoReconnect = false;
            WritePacket req = new ByteBufferWritePacket(ByteBuffer.allocate(IoChannelQueue.MAX_BUFFER_SIZE * 2));
            req.packetType = PacketType.TYPE_REQ;
            req.command = CMD;
            PacketInfoReq pi = new PacketInfoReq(client, null, dtc, req, new DtTime(10, TimeUnit.SECONDS),
                    (resp, ex) -> result.complete(ex), ctx -> new RefBufferDecoderCallback(), false);
            dtc.subQueue.enqueue(pi);
            assertTrue(dtc.subQueue.prepareWriteBuffer(dtc.workerStatus.ts));
            assertFalse(req.cleaned);
            assertSame(pi, dtc.pendingReqHead);

            // a response packet with an extra varint field appended after the body field
            ByteBufferWritePacket resp = new ByteBufferWritePacket(ByteBuffer.allocate(1));
            resp.packetType = PacketType.TYPE_RESP;
            resp.command = CMD;
            resp.seq = req.seq;
            ByteBuffer buf = ByteBuffer.allocate(resp.actualSize() + 2);
            assertTrue(resp.encode(new EncodeContext(dtc.workerStatus.buffers), buf));
            buf.putInt(0, buf.getInt(0) + 2);
            buf.put((byte) 0x08); // tag: index 1, varint
            buf.put((byte) 0x01);
            buf.flip();
            try {
                dtc.afterRead(true, buf);
                result.complete(new NetException("no parse exception thrown"));
            } catch (PbException e) {
                // the same exception is passed to end(false, ex) which fails the pending request
                thrown[0] = e;
            }
            assertNull(dtc.getPacket());
            assertEquals(0, dtc.workerStatus.pendingReqSize());
            // mimic NioWorker: the parse exception also closes the channel; the deferred
            // request callback must still receive the original parse exception
            client.worker.close(dtc, thrown[0]);
            assertTrue(req.cleaned);
            assertEquals(0, dtc.workerStatus.packetsToWrite);
        });
        Throwable ex = result.get(10, TimeUnit.SECONDS);
        assertEquals(PbException.class, ex.getClass());
        assertSame(thrown[0], ex);
        runInIoThread(() -> {
            assertTrue(dtc.isClosed());
            assertNull(dtc.peer.dtChannel);
        });
    }

    @Test
    public void testCloseFromEncoder() throws Exception {
        setup(() -> { }, 1000000);
        DtChannelImpl dtc = client.getPeers().get(0).dtChannel;
        CompletableFuture<Boolean> closedInEncoder = new CompletableFuture<>();
        ByteBufferWritePacket req = new ByteBufferWritePacket(ByteBuffer.allocate(1)) {
            @Override
            protected boolean encodeBody(EncodeContext context, ByteBuffer dest) {
                dtc.peer.shouldAutoReconnect = false;
                client.worker.close(dtc);
                closedInEncoder.complete(dtc.isClosed());
                return super.encodeBody(context, dest);
            }
        };
        req.command = Commands.CMD_PING;
        RpcFuture<RefBuffer> result = new RpcFuture<>();
        client.sendRequest(req, ctx -> new RefBufferDecoderCallback(), new DtTime(10, TimeUnit.SECONDS), result);
        assertFalse(closedInEncoder.get(10, TimeUnit.SECONDS));
        assertInstanceOf(NetException.class,
                assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS)).getCause());
        runInIoThread(() -> {
            assertFalse(dtc.getChannel().isOpen());
            assertTrue(req.cleaned);
            assertEquals(0, dtc.workerStatus.packetsToWrite);
            assertEquals(0, dtc.workerStatus.pendingReqSize());
            assertEquals(0, client.nioStatus.outPendingRequests);
            assertEquals(0, client.nioStatus.outPendingBytes);
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    public void testCascadingCloseFromPendingCallback(int cleanMode) throws Exception {
        setup(() -> { }, 1000000);
        NioServerConfig config = new NioServerConfig();
        config.port = OTHER_PORT;
        NioServer otherServer = new NioServer(config);
        otherServer.start();
        try {
            Peer otherPeer = client.addPeer(new HostPort("127.0.0.1", OTHER_PORT)).get(10, TimeUnit.SECONDS);
            client.connect(otherPeer).get(10, TimeUnit.SECONDS);
            DtChannelImpl second = otherPeer.dtChannel;
            RpcFuture<Void> pendingResult = new RpcFuture<>();
            RpcFuture<Void> queuedResult = new RpcFuture<>();
            ByteBufferWritePacket queued = new ByteBufferWritePacket(null);
            WorkerStatus ws = client.worker.workerStatus;
            runInIoThread(() -> {
                DtChannelImpl first = client.getPeers().get(0).dtChannel;
                first.peer.shouldAutoReconnect = false;
                second.peer.shouldAutoReconnect = false;
                WritePacket trigger = new EmptyBodyReqPacket(Commands.CMD_PING);
                trigger.packetType = PacketType.TYPE_REQ;
                DtTime timeout = new DtTime(ws.ts, 1, TimeUnit.NANOSECONDS);
                first.subQueue.enqueue(new PacketInfoReq(client, null, first, trigger, timeout,
                        (resp, ex) -> client.worker.close(second), null, false));
                assertDoesNotThrow(() -> first.subQueue.processWriteEvent(first.getChannel(), null, ws.ts));
                WritePacket pending = new EmptyBodyReqPacket(Commands.CMD_PING);
                pending.packetType = PacketType.TYPE_REQ;
                second.subQueue.enqueue(new PacketInfoReq(client, null, second, pending, new DtTime(10, TimeUnit.SECONDS),
                        pendingResult, null, false));
                assertTrue(second.subQueue.prepareWriteBuffer(ws.ts));
                queued.packetType = PacketType.TYPE_REQ;
                second.subQueue.enqueue(new PacketInfoReq(client, null, second, queued, new DtTime(10, TimeUnit.SECONDS),
                        queuedResult, null, false));
                if (cleanMode == 0) {
                    client.worker.close(first);
                } else if (cleanMode == 1) {
                    ws.cleanPendingReqByTimeout(WorkerStatus.nextBucketNanos(timeout.deadlineNanos));
                } else {
                    ws.cleanAllPendingReq();
                }
                assertFalse(pendingResult.isDone());
                assertFalse(queuedResult.isDone());
            });
            runInIoThread(() -> {
                assertTrue(pendingResult.isCompletedExceptionally());
                assertTrue(queuedResult.isCompletedExceptionally());
                assertTrue(queued.cleaned);
                assertFalse(second.getChannel().isOpen());
                assertEquals(0, ws.pendingReqSize());
                assertEquals(0, ws.packetsToWrite);
            });
        } finally {
            TestUtil.stop(otherServer);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPeerOperationFromDecoder(boolean remove) throws Exception {
        setup(() -> { }, 1000000);
        Peer peer = client.getPeers().get(0);
        DtChannelImpl dtc = peer.dtChannel;
        CompletableFuture<Boolean> completedAfterClose = new CompletableFuture<>();
        ByteBufferWritePacket req = new ByteBufferWritePacket(ByteBuffer.allocate(1));
        req.command = Commands.CMD_PING;
        client.sendRequest(req, ctx -> {
            CompletableFuture<Void> f = remove ? client.removePeer(peer.endPoint) : client.disconnect(peer);
            boolean completedInDecoder = f.isDone();
            CompletableFuture<Peer> addFuture = remove ? client.addPeer(peer.endPoint)
                    : CompletableFuture.completedFuture(null);
            f.thenCombine(addFuture, (v, newPeer) -> !completedInDecoder && (!remove || newPeer != peer)
                            && !dtc.getChannel().isOpen() && peer.dtChannel == null)
                    .whenComplete((v, ex) -> {
                        if (ex != null) {
                            completedAfterClose.completeExceptionally(ex);
                        } else {
                            completedAfterClose.complete(v);
                        }
                    });
            return new RefBufferDecoderCallback();
        }, new DtTime(10, TimeUnit.SECONDS), (resp, ex) -> {
            if (resp != null) {
                resp.clean();
            }
        });
        assertTrue(completedAfterClose.get(10, TimeUnit.SECONDS));
        if (remove) {
            runInIoThread(() -> {
                assertEquals(PeerStatus.removed, peer.status);
                assertFalse(client.getPeers().contains(peer));
                assertEquals(0, client.worker.workerStatus.retryConnect);
            });
            assertThrows(ExecutionException.class, () -> client.connect(peer).get(10, TimeUnit.SECONDS));
        } else {
            client.connect(peer).get(10, TimeUnit.SECONDS);
            assertNotSame(dtc, peer.dtChannel);
            NioServerClientTest.invoke(client);
        }
    }

    private static class BrokenRespPacket extends WritePacket {
        private final ByteBuffer body = ByteBuffer.allocate(BROKEN_RESP_BODY_SIZE);
        private int encodedBytes;

        @Override
        protected int calcActualBodySize() {
            return body.remaining();
        }

        @Override
        protected boolean encodeBody(EncodeContext context, ByteBuffer dest) {
            int n = Math.min(dest.remaining(), body.remaining());
            int oldLimit = body.limit();
            body.limit(body.position() + n);
            dest.put(body);
            body.limit(oldLimit);
            encodedBytes += n;
            if (encodedBytes > BROKEN_RESP_ENCODE_FAIL_SIZE) {
                throw new NetException("mock: response body encode fail");
            }
            return !body.hasRemaining();
        }
    }
}
