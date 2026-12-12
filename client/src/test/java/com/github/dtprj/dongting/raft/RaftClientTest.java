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

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.NioServer;
import com.github.dtprj.dongting.net.NioServerConfig;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.SimpleWritePacket;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    // ==================== Send Request (12 tests) ====================

    @Test
    public void testSendRequestHappyPath() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<ReadPacket<Void>> resultRef = new AtomicReference<>();
        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    } else {
                        resultRef.set(result);
                    }
                });

        assertEquals(1, client.sendCount);
        assertNotNull(client.lastSendCallback);

        // Simulate successful response
        ReadPacket<Void> resp = new ReadPacket<>();
        resp.respCode = CmdCodes.SUCCESS;
        client.completeLastSend(resp);

        assertNull(exRef.get());
        assertNotNull(resultRef.get());
    }

    @Test
    public void testSendRequestGroupNotFound() {
        client = new TestRaftClient();
        client.start();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(999, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        // NoSuchGroupException is passed directly to callback
        assertNotNull(exRef.get());
        assertInstanceOf(NoSuchGroupException.class, exRef.get());
    }

    @Test
    public void testSendRequestNotRaftLeaderRedirect() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        // Node 3 must be connected so redirect can succeed
        client.getNode(3).peer.status = PeerStatus.connected;

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        AtomicReference<ReadPacket<Void>> resultRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    } else {
                        resultRef.set(result);
                    }
                });

        assertEquals(1, client.sendCount);

        // Fail with NOT_RAFT_LEADER + extra indicating new leader is node 3
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                "3".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce);

        // Should have retried to node 3
        assertEquals(2, client.sendCount);

        // Complete the retry successfully
        ReadPacket<Void> resp = new ReadPacket<>();
        resp.respCode = CmdCodes.SUCCESS;
        client.completeLastSend(resp);

        assertNull(exRef.get());
        assertNotNull(resultRef.get());

        // Verify the group now has leader = node 3
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(3, gi.leader.nodeId);
    }

    @Test
    public void testSendRequestNotRaftLeaderNoExtra() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        assertEquals(1, client.sendCount);

        // Fail with NOT_RAFT_LEADER but no extra (no new leader info)
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader");
        client.failLastSend(nce);

        // Do not retry this request, but the next one must look up the leader.
        assertEquals(1, client.sendCount);
        assertSame(nce, exRef.get());
        assertNull(client.getGroupInfoManager().getGroup(1).leader);

        client.sendRequest(1, new MockWritePacket(true), DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, null);
        WaitUtil.waitUtil(() -> client.sendCount == 2);
        assertEquals(2, client.queryCount);
        client.completeLastSend(new ReadPacket<>());
    }

    @Test
    public void testSendRequestErrorCodeRetry() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        AtomicReference<ReadPacket<Void>> resultRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    } else {
                        resultRef.set(result);
                    }
                });

        assertEquals(1, client.sendCount);

        // Fail with NOT_INIT - should trigger updateLeader and retry
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_INIT, "not init");
        client.failLastSend(nce);

        WaitUtil.waitUtil(() -> client.sendCount == 2);

        // Complete the retry successfully
        ReadPacket<Void> resp = new ReadPacket<>();
        resp.respCode = CmdCodes.SUCCESS;
        client.completeLastSend(resp);

        assertNull(exRef.get());
        assertNotNull(resultRef.get());
    }

    @Test
    public void testLookupFailureBeforeAndAfterWait() {
        client = new TestRaftClient();
        client.start();
        CompletableFuture<GroupInfo> lookup = new CompletableFuture<>();
        DtTime timeout = client.createDefaultTimeout();
        CompletableFuture<GroupInfo> pending = client.awaitLookup(lookup, timeout, () -> new RaftTimeoutException("timeout"));
        RaftException failure = new RaftException("lookup failed");
        lookup.completeExceptionally(failure);
        CompletableFuture<GroupInfo> done = client.awaitLookup(lookup, timeout, () -> new RaftTimeoutException("timeout"));
        assertSame(failure, pending.handle((v, ex) -> ex).join());
        assertSame(failure, done.handle((v, ex) -> ex).join());
    }

    @Test
    public void testSendRequestNoLeaderUpdateFirst() throws Exception {
        client = new TestRaftClient();
        client.getNioClient().getConfig().maxOutRequests = 1;
        client.start();
        setupNodes();

        // Add group but without leader - all queries return pending futures initially
        // so the leader won't be resolved immediately
        CompletableFuture<QueryStatusResp> pending1 = new CompletableFuture<>();
        client.queryResponses.add(pending1);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNull(gi.leader);
        assertNotNull(gi.state.leaderLookup);

        // Now send request - should wait for leader to be found
        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> exRef.set(ex));

        // A waiting request must leave the only permit available for the next probe.
        assertEquals(0, client.sendCount);
        MockWritePacket probe = new MockWritePacket(false);
        probe.acquirePermitNoWait = true;
        assertTrue(client.getNioClient().acquirePermit(probe, timeout));
        client.getNioClient().releasePermit(probe);

        pending1.complete(createStatusResp(1, 2));
        WaitUtil.waitUtil(() -> client.sendCount == 1);
        assertTrue(request.acquirePermitNoWait);

        NetTimeoutException ex = new NetTimeoutException("response timeout");
        client.failLastSend(ex);
        assertSame(ex, exRef.get());
        GroupInfo selected = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, selected.route.firstFailMillis);
        assertEquals(0, selected.server(selected.leader).lastFailureMillis);
    }

    @Test
    public void testSendRequestCanRetryFalse() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        // canRetry() returns false by default, use MockWritePacket with canRetry=false
        MockWritePacket request = new MockWritePacket(false);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        assertEquals(1, client.sendCount);

        // Fail with NOT_RAFT_LEADER + extra
        NetCodeException nce = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                "3".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce);

        // Should NOT retry since canRetry() is false
        assertEquals(1, client.sendCount);
        assertNotNull(exRef.get());
    }

    @Test
    public void testSendRequestAlreadyRetried() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        client.getNode(3).peer.status = PeerStatus.connected;

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        assertEquals(1, client.sendCount);

        // First NOT_RAFT_LEADER triggers retry with retry=1
        NetCodeException nce1 = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "not leader",
                "3".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce1);

        assertEquals(2, client.sendCount);

        // Second NOT_RAFT_LEADER - retry=1 so should NOT retry again
        NetCodeException nce2 = new NetCodeException(CmdCodes.NOT_RAFT_LEADER, "still not leader",
                "1".getBytes(StandardCharsets.UTF_8));
        client.failLastSend(nce2);

        // Should NOT retry again
        assertEquals(2, client.sendCount);
        assertNotNull(exRef.get());
    }

    @Test
    public void testSendRequestSysError() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, gi.route.firstFailMillis);

        NetCodeException nce = new NetCodeException(CmdCodes.SYS_ERROR, "sys error");
        client.failLastSend(nce);

        assertSame(nce, exRef.get());
        assertEquals(1, client.sendCount);
        assertTrue(gi.route.firstFailMillis > 0);
        assertEquals(gi.route.firstFailMillis, gi.server(gi.leader).lastFailureMillis);
        assertTrue(gi.canSendToLeader());

        gi.route.firstFailMillis = System.currentTimeMillis() - 1_000;
        client.groupInfoManager.updateFirstLeaderFailTime(gi);
        assertFalse(gi.canSendToLeader());
        gi.route.firstFailMillis = Long.MAX_VALUE; // clock moved backwards
        assertFalse(gi.canSendToLeader());
    }

    @Test
    public void testSendRequestClientError() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        NetCodeException nce = new NetCodeException(CmdCodes.CLIENT_ERROR, "client error");
        client.failLastSend(nce);

        assertNotNull(exRef.get());
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(0, gi.route.firstFailMillis);
        assertEquals(1, client.sendCount);
    }

    @Test
    public void testSendRequestNonNetCodeException() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                timeout, (result, ex) -> {
                    if (ex != null) {
                        exRef.set(ex);
                    }
                });

        RuntimeException ex = new RuntimeException("connection reset");
        client.failLastSend(ex);

        assertNotNull(exRef.get());
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertTrue(gi.route.firstFailMillis > 0);
        assertEquals(1, client.sendCount);
    }

    @Test
    public void testSendRequestStopped() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        TestUtil.stop(client);

        MockWritePacket request = new MockWritePacket(true);
        DtTime timeout = new DtTime(Tick.tick(3000), TimeUnit.MILLISECONDS);

        assertThrows(IllegalStateException.class, () ->
                client.sendRequest(1, request, DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR,
                        timeout, (result, ex) -> {}));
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
        RaftClient raftClient = new RaftClient(new RaftClientConfig(), clientConfig);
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

            RaftServerEventPush push = new RaftServerEventPush(1, 2, RaftServerEventPush.EVENT_GROUP_STOP);
            server.sendOneWay(dtc, new SimpleWritePacket(Commands.RAFT_SERVER_EVENT_PUSH, push), timeout, (r, e) -> {});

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
