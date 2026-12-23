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
package com.github.dtprj.dongting.raft;

import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetPermitException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.NioServer;
import com.github.dtprj.dongting.net.NioServerConfig;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.RpcFuture;
import com.github.dtprj.dongting.net.SimpleWritePacket;
import com.github.dtprj.dongting.net.WorkerThread;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class RaftClientTest extends RaftClientTestBase {

    // ==================== Node Management (6 tests) ====================

    @Test
    public void testClientAddNode() {
        client = new TestRaftClient();
        client.start();
        client.clientAddNode("1,127.0.0.1:40001;2,127.0.0.1:40002;3,127.0.0.1:40003");

        assertNotNull(client.getNode(1));
        assertNotNull(client.getNode(2));
        assertNotNull(client.getNode(3));
        assertEquals(1, client.getNode(1).nodeId);
        assertEquals(2, client.getNode(2).nodeId);
        assertEquals(3, client.getNode(3).nodeId);
        assertNotNull(client.getNode(1).peer);
        assertNotNull(client.getNode(2).peer);
        assertNotNull(client.getNode(3).peer);
    }

    @Test
    public void testClientAddNodeDuplicateNodeId() {
        client = new TestRaftClient();
        client.start();
        client.clientAddNode("1,127.0.0.1:40001");
        assertThrows(RaftException.class, () ->
                client.clientAddNode("1,127.0.0.1:40002"));
    }

    @Test
    public void testClientAddNodeDuplicateHostPort() {
        client = new TestRaftClient();
        client.start();
        client.clientAddNode("1,127.0.0.1:40001");
        assertThrows(RaftException.class, () ->
                client.clientAddNode("2,127.0.0.1:40001"));
    }

    @Test
    public void testClientAddNodeWhenNotRunning() {
        client = new TestRaftClient();
        assertThrows(IllegalStateException.class, () ->
                client.clientAddNode("1,127.0.0.1:40001"));
    }

    @Test
    public void testClientRemoveNode() {
        client = new TestRaftClient();
        client.start();
        client.clientAddNode("1,127.0.0.1:40001;2,127.0.0.1:40002");
        assertNotNull(client.getNode(1));
        assertNotNull(client.getNode(2));

        client.clientRemoveNode(1);
        assertNull(client.getNode(1));
        assertNotNull(client.getNode(2));
    }

    @Test
    public void testClientRemoveNodeInUse() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        assertThrows(RaftException.class, () -> client.clientRemoveNode(1));
    }

    // ==================== Send Request ====================

    private CompletableFuture<ReadPacket<Void>> send(int groupId, WritePacket request) {
        RpcFuture<Void> result = new RpcFuture<>();
        client.sendRequest(groupId, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS), result);
        return result;
    }

    private static Throwable failure(CompletableFuture<?> result) {
        return assertThrows(ExecutionException.class,
                () -> result.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause();
    }

    @Test
    public void testSendRequestHappyPath() throws Exception {
        client = new TestRaftClient();
        client.getConfig().useBizExecutor = false;
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));
        assertEquals(1, client.sendCount);
        assertNotNull(client.lastSendCallback);

        CompletableFuture<Thread> callbackThread = result.thenApply(r -> Thread.currentThread());
        ReadPacket<Void> resp = new ReadPacket<>();
        resp.respCode = CmdCodes.SUCCESS;
        client.getNioClient().runInIoThread(() -> client.completeLastSend(resp));
        assertInstanceOf(WorkerThread.class, callbackThread.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertSame(resp, result.getNow(null));
    }

    @Test
    public void testSendRequestGroupNotFound() {
        client = new TestRaftClient();
        client.start();

        assertInstanceOf(NoSuchGroupException.class, failure(send(999, new MockWritePacket(true))));
    }

    @Test
    public void testLeaderLookupAndRedirectInBizThread() throws Exception {
        client = new TestRaftClient();
        client.getNioClient().getConfig().bizThreads = 1;
        client.getNioClient().getConfig().maxOutRequests = 1;
        client.start();
        setupNodes();
        setupGroupWithLeader();

        // Without a redirect the first request fails and invalidates the cached leader.
        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader");
        client.failLastSend(nce);
        assertSame(nce, failure(result));
        assertEquals(1, client.sendCount);
        assertNull(client.getGroupInfoManager().getGroup(1).leader);

        // The sole biz thread waits through both the lookup and a redirect to node 3.
        Future<ReadPacket<Void>> sync = client.getNioClient().getBizExecutor().submit(() ->
                client.sendRequest(1, new MockWritePacket(true), DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                        new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS)));
        WaitUtil.waitUtil(() -> client.sendCount == 2, Tick.tick(1000));
        assertEquals(2, client.queryCount);
        client.ioExecutor.execute(() -> client.failLastSend(
                new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                        "leaderId=3;retryable=true".getBytes(StandardCharsets.UTF_8))));
        WaitUtil.waitUtil(() -> client.sendCount == 3, Tick.tick(1000));
        assertSame(client.getNode(3), client.getGroupInfoManager().getGroup(1).leader);
        ReadPacket<Void> resp = new ReadPacket<>();
        client.ioExecutor.execute(() -> client.completeLastSend(resp));
        assertSame(resp, sync.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertPermitAvailable(client);
    }

    @Test
    public void testRetryWithSinglePermit() throws Exception {
        NioServerConfig sc = new NioServerConfig();
        sc.port = TestPorts.getPort();
        NioServer server = new NioServer(sc);
        AtomicInteger attempts = new AtomicInteger();
        CompletableFuture<ReqContext> retryProbe = new CompletableFuture<>();
        server.register(Commands.RAFT_QUERY_STATUS, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext ctx) {
                packet.clean();
                if (attempts.get() == 0) {
                    return new EncodableBodyWritePacket(createStatusResp(1, 1));
                }
                retryProbe.complete(ctx);
                return null;
            }
        });
        server.register(Commands.DTKV_GET, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext ctx) {
                packet.clean();
                return new EmptyBodyRespPacket(attempts.incrementAndGet() == 1 ? CmdCodes.NOT_INIT : CmdCodes.SUCCESS);
            }
        });
        WritePacket request = new SimpleWritePacket(Commands.DTKV_GET, null);
        NioClientConfig cc = new NioClientConfig();
        cc.bizThreads = 1;
        cc.maxOutRequests = 1;
        cc.maxOutBytes = request.calcMaxPacketSize(); // Even an idle client cannot fit a status probe in this budget.
        RaftClient raftClient = new RaftClient(new RaftClientConfig(), cc);
        try {
            server.start();
            raftClient.start();
            raftClient.clientAddNode("1,127.0.0.1:" + sc.port);
            raftClient.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1});
            DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);
            RpcFuture<Void> result = new RpcFuture<>();
            raftClient.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, timeout, result);

            ReqContext probe = retryProbe.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            WritePacket next = new SimpleWritePacket(Commands.CMD_PING, null);
            next.acquirePermitNoWait = true;
            assertThrows(NetPermitException.class, () -> raftClient.getNioClient().acquirePermit(next, timeout));

            // The sole biz thread can make a synchronous request to the now known leader.
            Thread biz = raftClient.getNioClient().getBizExecutor().submit(Thread::currentThread)
                    .get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            CompletableFuture<ReadPacket<Void>> nested = result.thenApply(r -> {
                assertSame(biz, Thread.currentThread());
                assertNotNull(r);
                return raftClient.sendRequest(1, new SimpleWritePacket(Commands.DTKV_GET, null),
                        DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, timeout);
            });
            probe.writeRespInBizThreads(new EncodableBodyWritePacket(createStatusResp(1, 1)));
            assertNotNull(nested.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertEquals(3, attempts.get());
            assertPermitAvailable(raftClient);
        } finally {
            TestUtil.stop(raftClient, server);
        }
    }

    @Test
    public void testLeaderLookupWithSingleBizThreadAndPermit() throws Exception {
        NioServerConfig sc = new NioServerConfig();
        sc.port = TestPorts.getPort();
        NioServer server = new NioServer(sc);
        CompletableFuture<ReqContext> firstProbe = new CompletableFuture<>();
        server.register(Commands.RAFT_QUERY_STATUS, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext ctx) {
                packet.clean();
                return firstProbe.complete(ctx) ? null : new EncodableBodyWritePacket(createStatusResp(2, 1));
            }
        });
        NioClientConfig cc = new NioClientConfig();
        cc.bizThreads = 1;
        cc.maxOutRequests = 1;
        RaftClient raftClient = new RaftClient(new RaftClientConfig(), cc);
        raftClient.getConfig().probeTimeoutMillis = Tick.tick(3000);
        try {
            server.start();
            raftClient.start();
            raftClient.clientAddNode("1,127.0.0.1:" + sc.port);
            GroupInfoManager manager = raftClient.getGroupInfoManager();
            manager.addOrUpdateGroup(1, new int[]{1});
            ReqContext probe = firstProbe.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            CompletableFuture<Thread> delivery = manager.fetchLeader(1).thenApply(g -> Thread.currentThread());
            manager.addOrUpdateGroup(2, new int[]{1});

            RpcFuture<Void> a = new RpcFuture<>();
            RpcFuture<Void> b = new RpcFuture<>();
            CompletableFuture<Thread> sendingB = new CompletableFuture<>();
            DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);
            DecoderCallbackCreator<Void> decoder = DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR;
            raftClient.sendRequest(2, new SimpleWritePacket(Commands.CMD_PING, null), decoder, timeout, (r, ex) -> {
                if (ex != null) {
                    sendingB.completeExceptionally(ex);
                    return;
                }
                raftClient.sendRequest(1, new SimpleWritePacket(Commands.CMD_PING, null), decoder, timeout, a);
                sendingB.complete(Thread.currentThread());
                raftClient.sendRequest(2, new SimpleWritePacket(Commands.CMD_PING, null), decoder, timeout, b);
            });
            Thread biz = sendingB.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            // Only A's response can release the permit B is waiting for.
            WaitUtil.waitUtil(() -> biz.getState() == Thread.State.TIMED_WAITING, Tick.tick(1000));
            probe.writeRespInBizThreads(new EncodableBodyWritePacket(createStatusResp(1, 1)));
            assertNotNull(a.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertNotNull(b.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertSame(biz, delivery.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertPermitAvailable(raftClient);
        } finally {
            TestUtil.stop(raftClient, server);
        }
    }

    private static void assertPermitAvailable(RaftClient client) throws InterruptedException {
        MockWritePacket next = new MockWritePacket(false);
        next.acquirePermitNoWait = true;
        assertTrue(client.getNioClient().acquirePermit(next, client.createDefaultTimeout()));
        client.getNioClient().releasePermit(next);
    }

    @Test
    public void testLookupFailureBeforeAndAfterWait() throws Exception {
        client = new TestRaftClient();
        client.getNioClient().getConfig().maxOutRequests = 1;
        client.start();
        setupNodes();
        CompletableFuture<QueryStatusResp> probe = new CompletableFuture<>();
        client.queryResponses.add(probe);
        client.groupInfoManager.addOrUpdateGroup(1, new int[]{1});
        CompletableFuture<GroupInfo> lookup = client.groupInfoManager.updateLeaderInfo(
                client.groupInfoManager.getGroup(1), false);
        DtTime timeout = client.createDefaultTimeout();
        CompletableFuture<ReadPacket<Void>> pending = send(1, new MockWritePacket(true));
        TimeoutException ex = new TimeoutException("lookup failed");
        probe.completeExceptionally(ex);
        assertSame(ex, failure(pending));
        assertEquals(0, client.sendCount);
        assertPermitAvailable(client);

        CompletableFuture<Throwable> done = new CompletableFuture<>();
        client.awaitLookup(lookup, timeout, 1, true, (group, failure) ->
                done.complete(client.getNioClient().isIoThread() ? failure : null));
        assertSame(ex, done.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
    }

    @Test
    public void testLeaderWaitTimeoutAndGroupRemoval() throws Exception {
        client = new TestRaftClient();
        client.getNioClient().getConfig().bizThreads = 1;
        client.getNioClient().getConfig().maxOutRequests = 1;
        client.getConfig().useBizExecutor = false;
        client.start();
        setupNodes();
        CompletableFuture<QueryStatusResp> probe = new CompletableFuture<>();
        client.queryResponses.add(probe);
        client.groupInfoManager.addOrUpdateGroup(1, new int[]{1});
        CompletableFuture<GroupInfo> leader = client.groupInfoManager.fetchLeader(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        client.executeInBizExecutor(release::join);
        try {
            RpcFuture<Void> first = new RpcFuture<>();
            client.sendRequest(1, new MockWritePacket(true), DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                    new DtTime(Tick.tick(20), TimeUnit.MILLISECONDS), first);
            assertInstanceOf(RaftTimeoutException.class, failure(first));
            assertPermitAvailable(client);

            CompletableFuture<ReadPacket<Void>> second = send(1, new MockWritePacket(true));
            assertEquals(1, client.queryCount);
            client.groupInfoManager.removeGroup(1);
            assertInstanceOf(NoSuchGroupException.class, failure(second));
            assertPermitAvailable(client);
            assertFalse(leader.isDone());
        } finally {
            release.complete(null);
        }
        assertInstanceOf(NoSuchGroupException.class, failure(leader));
        probe.complete(createStatusResp(1, 1));
        assertEquals(0, client.sendCount);
    }

    @Test
    public void testSendRequestNoLeaderUpdateFirst() throws Exception {
        client = new TestRaftClient();
        MockWritePacket request = new MockWritePacket(true);
        client.getNioClient().getConfig().maxOutBytes = request.calcMaxPacketSize();
        client.start();
        setupNodes();

        CompletableFuture<QueryStatusResp> probe = new CompletableFuture<>();
        client.queryResponses.add(probe);
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        CompletableFuture<ReadPacket<Void>> result = send(1, request);

        // A request waiting for the leader already counts against maxOutBytes.
        assertEquals(0, client.sendCount);
        MockWritePacket next = new MockWritePacket(false);
        next.acquirePermitNoWait = true;
        assertInstanceOf(NetPermitException.class, failure(send(1, next)));

        probe.complete(createStatusResp(1, 2));
        WaitUtil.waitUtil(() -> client.sendCount == 1);

        NetTimeoutException ex = new NetTimeoutException("response timeout");
        client.failLastSend(ex);
        assertSame(ex, failure(result));
        assertPermitAvailable(client);
        GroupInfo selected = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, selected.firstFailMillis);
        assertEquals(0, selected.server(selected.leader).lastFailureMillis);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLeaderChangedBeforeSend(boolean membershipChange) throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        CompletableFuture<QueryStatusResp> probe = new CompletableFuture<>();
        client.queryResponses.add(probe);
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 3)));
        GroupInfoManagerImpl manager = client.groupInfoManager;
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(false));

        // Change the route before IO delivers the first lookup result to the request.
        client.ioExecutor.execute(() -> {
            probe.complete(createStatusResp(1, 2));
            if (membershipChange) {
                manager.addOrUpdateGroup(1, new int[]{1, 3});
            } else {
                manager.updateLeaderFromExtra(null, manager.getGroup(1));
            }
        });
        WaitUtil.waitUtil(() -> client.sendCount == 1, Tick.tick(1000));
        assertSame(client.getNode(3).peer, client.lastSendPeer);
        assertEquals(2, client.queryCount);

        NetCodeException ex = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader");
        client.failLastSend(ex);
        assertSame(ex, failure(result));
        assertNull(manager.getGroup(1).leader);
        assertEquals(1, client.sendCount);
    }

    @ParameterizedTest
    @CsvSource({"false, 'leaderId=3;retryable=true', 3",
            "true, 'leaderId=3;retryable=false', 3",
            "true, 'leaderId=0;retryable=true', 0"})
    public void testUpdateLeaderWithoutRetry(boolean canRetry, String extra, int expectedLeaderId) {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(canRetry));
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                extra.getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce);

        assertEquals(1, client.sendCount);
        assertSame(nce, failure(result));
        RaftNode expected = expectedLeaderId == 0 ? null : client.getNode(expectedLeaderId);
        assertSame(expected, client.getGroupInfoManager().getGroup(1).leader);
    }

    @Test
    public void testSendRequestAlreadyRetried() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));
        assertEquals(1, client.sendCount);

        NetCodeException nce1 = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                "leaderId=3;retryable=true".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce1);

        assertEquals(2, client.sendCount);
        assertSame(client.getNode(3), client.getGroupInfoManager().getGroup(1).leader);

        NetCodeException nce2 = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "still not leader",
                "leaderId=1;retryable=true".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce2);

        assertEquals(2, client.sendCount);
        assertSame(nce2, failure(result));
        assertSame(client.getNode(1), client.getGroupInfoManager().getGroup(1).leader);
    }

    @ParameterizedTest
    @CsvSource({"true, 'retryable=true'", "false, 'retryable=false'"})
    public void testGroupStopRetryable(boolean retryable, String extra) throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));
        NetCodeException nce = new NetCodeException(CmdCodes.RAFT_GROUP_STOPPED, "group stopped",
                extra.getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce);

        if (retryable) {
            WaitUtil.waitUtil(() -> client.sendCount == 2, Tick.tick(1000));
            ReadPacket<Void> resp = new ReadPacket<>();
            client.completeLastSend(resp);
            assertSame(resp, result.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        } else {
            assertEquals(1, client.sendCount);
            assertSame(nce, failure(result));
        }
    }

    @Test
    public void testSendRequestSysError() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, gi.firstFailMillis);

        NetCodeException nce = new NetCodeException(CmdCodes.SYS_ERROR, "sys error");
        client.failLastSend(nce);

        assertSame(nce, failure(result));
        assertEquals(1, client.sendCount);
        assertTrue(gi.firstFailMillis > 0);
        assertEquals(gi.firstFailMillis, gi.server(gi.leader).lastFailureMillis);
        assertTrue(gi.canSendToLeader());

        gi.firstFailMillis = System.currentTimeMillis() - 1_000;
        client.groupInfoManager.updateFirstLeaderFailTime(gi);
        assertFalse(gi.canSendToLeader());
        gi.firstFailMillis = Long.MAX_VALUE; // clock moved backwards
        assertFalse(gi.canSendToLeader());
    }

    @Test
    public void testSendRequestClientError() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));

        NetCodeException nce = new NetCodeException(CmdCodes.CLIENT_ERROR, "client error");
        client.failLastSend(nce);

        assertSame(nce, failure(result));
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, gi.firstFailMillis);
        assertEquals(1, client.sendCount);
    }

    @Test
    public void testSendRequestNonNetCodeException() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<ReadPacket<Void>> result = send(1, new MockWritePacket(true));

        RuntimeException ex = new RuntimeException("connection reset");
        client.failLastSend(ex);

        assertSame(ex, failure(result));
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertTrue(gi.firstFailMillis > 0);
        assertEquals(1, client.sendCount);
    }

    @Test
    public void testSendRequestStopped() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        TestUtil.stop(client);

        assertThrows(IllegalStateException.class, () -> send(1, new MockWritePacket(true)));
    }

    // ==================== Server Event Push ====================

    @Test
    public void testServerEventPush() throws Exception {
        int port = TestPorts.getPort();
        NioServerConfig serverConfig = new NioServerConfig();
        serverConfig.port = port;
        NioServer server = new NioServer(serverConfig);
        NioClientConfig clientConfig = new NioClientConfig("RaftClientTest");
        clientConfig.hostPorts = Collections.singletonList(new HostPort("127.0.0.1", port));
        clientConfig.bizThreads = 1;
        clientConfig.maxInRequests = 1;
        RaftClient raftClient = new RaftClient(new RaftClientConfig(), clientConfig);
        CompletableFuture<Void> busy = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        raftClient.getNioClient().register(Commands.DTKV_GET, new NioServer.PingProcessor() {
            @Override
            public WritePacket process(ReadPacket<RefBuffer> packet, ReqContext ctx) {
                packet.clean();
                busy.complete(null);
                release.join();
                return null;
            }
        });
        CompletableFuture<Boolean> pushOnIo = new CompletableFuture<>();
        CompletableFuture<Boolean> changeOnIo = new CompletableFuture<>();
        raftClient.internalServerEventListeners.add(new ServerEventListener() {
            @Override
            public void onServerEvent(RaftServerEventPush event) {
                pushOnIo.complete(raftClient.getNioClient().isIoThread());
            }

            @Override
            public void onGroupChanged(int groupId) {
                changeOnIo.complete(groupId == 1 && raftClient.getNioClient().isIoThread());
            }
        });
        LinkedBlockingQueue<RaftServerEventPush> events = new LinkedBlockingQueue<>();
        AtomicInteger faultyCount = new AtomicInteger();
        ServerEventListener faultyListener = ev -> {
            faultyCount.incrementAndGet();
            throw new RuntimeException("mock listener error");
        };
        raftClient.addServerEventListener(faultyListener);
        raftClient.addServerEventListener(events::add);
        // duplicate registration is rejected
        assertFalse(raftClient.addServerEventListener(faultyListener));
        try {
            server.start();
            raftClient.start();
            raftClient.getNioClient().waitStart(new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS));
            DtChannel dtc = server.getClients().values().iterator().next();
            DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

            // Occupy the only biz thread and incoming request slot.
            server.sendOneWay(dtc, new SimpleWritePacket(Commands.DTKV_GET, null), timeout, (r, e) -> {});
            busy.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            raftClient.fireGroupChanged(1);
            RaftServerEventPush push = new RaftServerEventPush(1, 2, RaftServerEventPush.EVENT_GROUP_STOP);
            server.sendOneWay(dtc, new SimpleWritePacket(Commands.RAFT_SERVER_EVENT_PUSH, push), timeout, (r, e) -> {});
            RpcFuture<Void> ping = new RpcFuture<>();
            server.sendRequest(dtc, new SimpleWritePacket(Commands.CMD_PING, null),
                    DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, timeout, ping);
            assertNotNull(ping.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertTrue(changeOnIo.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertTrue(pushOnIo.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertTrue(events.isEmpty());
            release.complete(null);

            RaftServerEventPush received = events.poll(Tick.tick(3000), TimeUnit.MILLISECONDS);
            assertNotNull(received);
            assertEquals(1, received.groupId);
            assertEquals(2, received.nodeId);
            assertEquals(RaftServerEventPush.EVENT_GROUP_STOP, received.eventType);
            // the faulty listener is registered first, so faultyCount is visible once poll() returns
            assertEquals(1, faultyCount.get());

            assertTrue(raftClient.removeServerEventListener(faultyListener));
            assertFalse(raftClient.removeServerEventListener(faultyListener));
            RaftServerEventPush serverStop = new RaftServerEventPush(0, 3, RaftServerEventPush.EVENT_SERVER_STOP);
            server.sendOneWay(dtc, new SimpleWritePacket(Commands.RAFT_SERVER_EVENT_PUSH, serverStop), timeout, (r, e) -> {});

            received = events.poll(Tick.tick(3000), TimeUnit.MILLISECONDS);
            assertNotNull(received);
            assertEquals(0, received.groupId);
            assertEquals(3, received.nodeId);
            assertEquals(RaftServerEventPush.EVENT_SERVER_STOP, received.eventType);
            assertEquals(1, faultyCount.get());
        } finally {
            release.complete(null);
            TestUtil.stop(raftClient, server);
        }
    }

    // ==================== MockWritePacket ====================

    private static class MockWritePacket extends WritePacket {
        private final boolean retryable;

        MockWritePacket(boolean retryable) {
            this.retryable = retryable;
        }

        @Override
        protected int calcActualBodySize() {
            return 0;
        }

        @Override
        protected boolean encodeBody(com.github.dtprj.dongting.codec.EncodeContext context, ByteBuffer dest) {
            return true;
        }

        @Override
        public boolean canRetry() {
            return retryable;
        }
    }
}
