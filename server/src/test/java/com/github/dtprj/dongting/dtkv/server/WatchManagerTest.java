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
package com.github.dtprj.dongting.dtkv.server;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvListener;
import com.github.dtprj.dongting.dtkv.KvReq;
import com.github.dtprj.dongting.dtkv.KvStatusResp;
import com.github.dtprj.dongting.dtkv.WatchEvent;
import com.github.dtprj.dongting.dtkv.WatchManager;
import com.github.dtprj.dongting.dtkv.WatchNotify;
import com.github.dtprj.dongting.dtkv.WatchNotifyReq;
import com.github.dtprj.dongting.dtkv.WatchReq;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.RaftServerEventPush;
import com.github.dtprj.dongting.raft.server.RaftCallback;
import com.github.dtprj.dongting.raft.server.RaftInput;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.server.ServerTestBase;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.raft.test.MockExecutors;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import com.github.dtprj.dongting.util.MockRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class WatchManagerTest implements KvListener {

    private static Server server;
    private static int groupId;
    private static String serviceServersStr;
    private KvClient client;
    private MockRaftClient raftClient;
    private MockWatchManager manager;
    private ConcurrentLinkedQueue<WatchEvent> events;

    private AtomicInteger mockSyncExCount;
    private AtomicInteger mockQueryStatusExCount;
    private AtomicInteger mockSyncBizCodeCount;
    private AtomicInteger mockWatchLostCount;
    private int mockWatchLostWatchCount;
    private int mockWatchLostOkNodeId;
    private AtomicInteger syncReqCount;
    private AtomicInteger syncRespCount;
    private AtomicInteger queryRespCount;

    @Override
    public void onUpdate(WatchEvent event) {
        events.add(event);
    }

    @BeforeAll
    public static void initServer() throws Exception {
        server = new Server();
        server.startServers();
    }

    @AfterAll
    public static void stopServer() {
        server.stopServers();
    }

    private static class Server extends ServerTestBase {
        ServerInfo s1;
        ServerInfo s2;
        ServerInfo s3;

        public void startServers() throws Exception {
            String servers = replicateServers(1, 2, 3);
            String members = "1,2,3";
            String observers = "";
            WatchManagerTest.serviceServersStr = serviceServers(1, 2, 3);

            s1 = createServer(1, servers, members, observers);
            s2 = createServer(2, servers, members, observers);
            s3 = createServer(3, servers, members, observers);
            waitStart(s1);
            waitStart(s2);
            waitStart(s3);
            ServerInfo leader = waitLeaderElectAndGetLeaderId(groupId, s1, s2, s3);
            WatchManagerTest.groupId = groupId;
            // add first item and make raft index in statemachine greater than 0
            KvReq req = new KvReq(groupId, "aaa".getBytes(), "bbb".getBytes());
            CompletableFuture<Long> f = new CompletableFuture<>();
            RaftCallback c = new RaftCallback() {
                @Override
                public void success(long raftIndex, Object result) {
                    f.complete(raftIndex);
                }

                @Override
                public void fail(Throwable ex) {
                    f.completeExceptionally(ex);
                }
            };
            RaftReqData rd = RaftReqData.build(LogHeader.TYPE_NORMAL, DtKV.BIZ_TYPE_PUT, req);
            RaftInput i = RaftInput.create(rd, null, req,
                    new DtTime(3, TimeUnit.SECONDS), false, c);
            leader.raftServer.getRaftGroup(groupId).submitLinearTask(i);
            long firstIndex = f.get();
            // wait every server has applied the first item
            waitFirstItemApplied(s1, firstIndex);
            waitFirstItemApplied(s2, firstIndex);
            waitFirstItemApplied(s3, firstIndex);
        }

        private void waitFirstItemApplied(ServerInfo si, long index) {
            WaitUtil.waitUtil(() -> si.gc.raftStatus.getLastApplied() >= index,
                    si.gc.raftStatus.fiberGroup.getExecutor());
        }

        public void stopServers() {
            waitStop(s1);
            waitStop(s2);
            waitStop(s3);
        }

        @Override
        protected void config(KvServerConfig config) {
            config.watchDispatchIntervalMillis = 1;
        }

        private long put(int leaderId, String key, String value) throws Exception {
            KvReq req = new KvReq(WatchManagerTest.groupId, key.getBytes(), value.getBytes());
            CompletableFuture<Long> f = new CompletableFuture<>();
            RaftCallback c = new RaftCallback() {
                @Override
                public void success(long raftIndex, Object result) {
                    f.complete(raftIndex);
                }

                @Override
                public void fail(Throwable ex) {
                    f.completeExceptionally(ex);
                }
            };
            RaftReqData rd = RaftReqData.build(LogHeader.TYPE_NORMAL, DtKV.BIZ_TYPE_PUT, req);
            RaftInput i = RaftInput.create(rd, null, req, new DtTime(3, TimeUnit.SECONDS), false, c);
            ServerInfo si = leaderId == 1 ? s1 : leaderId == 2 ? s2 : s3;
            si.raftServer.getRaftGroup(WatchManagerTest.groupId).submitLinearTask(i);
            return f.get(5, TimeUnit.SECONDS);
        }
    }

    @BeforeEach
    public void setup() {
        events = new ConcurrentLinkedQueue<>();
        mockSyncExCount = null;
        mockQueryStatusExCount = null;
        mockSyncBizCodeCount = null;
        mockWatchLostCount = null;
        mockWatchLostWatchCount = 0;
        mockWatchLostOkNodeId = 0;
        syncReqCount = new AtomicInteger();
        syncRespCount = new AtomicInteger();
        queryRespCount = new AtomicInteger();
        client = null;
        manager = null;
    }

    private class MockWatchManager extends WatchManager {

        volatile RaftNode lastSyncNode;
        volatile boolean lastSyncAll;
        volatile int lastNotifyNodeId;
        CompletableFuture<RpcCallback<KvStatusResp>> pendingQueryOnNode1;

        protected MockWatchManager(KvClient kvClient, Supplier<Boolean> stopped, long heartbeatIntervalMillis,
                                   long reRegisterJitterMillis, long permitRetryMillis) {
            super(kvClient, stopped, heartbeatIntervalMillis, reRegisterJitterMillis, permitRetryMillis);
        }

        @Override
        protected void sendSyncReq(RaftNode n, WatchReq req, RpcCallback<Void> c) {
            lastSyncAll = req.syncAll;
            lastSyncNode = n;
            syncReqCount.incrementAndGet();
            final RpcCallback<Void> orig = c;
            c = (frame, ex) -> {
                try {
                    orig.call(frame, ex);
                } finally {
                    syncRespCount.incrementAndGet();
                }
            };
            if (mockSyncBizCodeCount != null && mockSyncBizCodeCount.getAndDecrement() > 0) {
                ReadPacket<Void> p = new ReadPacket<>();
                p.respCode = CmdCodes.SUCCESS;
                p.bizCode = KvCodes.INSTALL_SNAPSHOT;
                c.call(p, null);
            } else if (mockSyncExCount == null || mockSyncExCount.getAndDecrement() <= 0) {
                super.sendSyncReq(n, req, c);
            } else {
                c.call(null, new MockRuntimeException());
            }
        }

        @Override
        protected void sendQueryStatusReq(RaftNode n, int groupId, DtTime timeout, RpcCallback<KvStatusResp> c) {
            if (n.nodeId == 1 && pendingQueryOnNode1 != null && pendingQueryOnNode1.complete(c)) {
                return;
            }
            final RpcCallback<KvStatusResp> orig = c;
            c = (frame, ex) -> {
                try {
                    orig.call(frame, ex);
                } finally {
                    queryRespCount.incrementAndGet();
                }
            };
            boolean mockWatchLost = mockWatchLostCount != null && mockWatchLostCount.get() > 0
                    && (mockWatchLostOkNodeId <= 0 || n.nodeId == mockWatchLostOkNodeId);
            if (mockWatchLost && mockWatchLostCount.getAndDecrement() > 0) {
                QueryStatusResp s = new QueryStatusResp();
                s.setInitFinished(true);
                s.setReadyForLocalRead(true);
                s.role = RaftRole.follower.code;
                KvStatusResp resp = new KvStatusResp();
                resp.raftServerStatus = s;
                resp.watchCount = mockWatchLostWatchCount;
                ReadPacket<KvStatusResp> p = new ReadPacket<>();
                p.respCode = CmdCodes.SUCCESS;
                p.setBody(resp);
                c.call(p, null);
            } else if (mockQueryStatusExCount == null || mockQueryStatusExCount.getAndDecrement() <= 0) {
                super.sendQueryStatusReq(n, groupId, timeout, c);
            } else {
                c.call(null, new MockRuntimeException());
            }
        }

        @Override
        protected WritePacket processNotify(WatchNotifyReq req) {
            lastNotifyNodeId = req.nodeId;
            return super.processNotify(req);
        }
    }

    private static class MockRaftClient extends RaftClient {
        private volatile ExecutorService executor;

        void setExecutor(ExecutorService es) {
            executor = es;
        }

        @Override
        public Future<?> submitInBizExecutor(Runnable task) {
            ExecutorService es = executor;
            return es != null ? es.submit(task) : super.submitInBizExecutor(task);
        }

        @Override
        public void executeInBizExecutor(Runnable task) {
            ExecutorService es = executor;
            if (es != null) {
                es.execute(task);
                return;
            }
            super.executeInBizExecutor(task);
        }
    }

    private void init(long heartbeatIntervalMillis, boolean setListener) {
        raftClient = new MockRaftClient();
        client = new KvClient(new KvClientConfig(), raftClient) {
            @Override
            protected WatchManager createClientWatchManager() {
                return new MockWatchManager(this, () -> getStatus() >= STATUS_PREPARE_STOP,
                        Tick.tick(heartbeatIntervalMillis), 0, 0);
            }
        };
        raftClient.start();
        client.start();
        raftClient.clientAddNode(serviceServersStr);
        raftClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{1, 2, 3});
        manager = (MockWatchManager) client.getWatchManager();
        if (setListener) {
            manager.setListener(this, MockExecutors.ioExecutor());
        }
    }

    @AfterEach
    public void teardown() {
        client.stop(new DtTime(1, TimeUnit.SECONDS), true);
        raftClient.stop(new DtTime(1, TimeUnit.SECONDS));
    }

    private static class PushEvent {
        final long raftIndex;
        final String key;
        final String value;

        private PushEvent(long raftIndex, String key, String value) {
            this.raftIndex = raftIndex;
            this.key = key;
            this.value = value;
        }
    }

    private void waitForEvents(PushEvent... expectEvents) {
        ArrayList<PushEvent> expectEventsList = new ArrayList<>();
        for (PushEvent e : expectEvents) {
            if (e != null) {
                expectEventsList.add(e);
            }
        }
        WaitUtil.waitUtil(() -> {
            if (events.isEmpty()) {
                return false;
            }
            WatchEvent e = events.poll();
            return checkEvent(expectEventsList, e);
        });
    }

    private Boolean checkEvent(ArrayList<PushEvent> expectEventsList, WatchEvent e) {
        for (Iterator<PushEvent> it = expectEventsList.iterator(); it.hasNext(); ) {
            PushEvent expect = it.next();
            if (expect.key.equals(new String(e.key))) {
                String value = expect.value;
                String actualValue = e.value == null ? null : new String(e.value);
                // notice that the watch may process by a follower and it's data is not latest
                if (value == null && actualValue != null || value != null && !value.equals(actualValue)) {
                    System.out.println("got event value not match, expect: " + value + ", actual: " + actualValue);
                    return false;
                }
                if (expect.raftIndex > 0) {
                    assertEquals(expect.raftIndex, e.raftIndex);
                }
                it.remove();
                return expectEventsList.isEmpty();
            }
        }
        throw new AssertionError("unexpected event: " + new String(e.key));
    }

    @Test
    public void testInvalidParams() {
        init(1000, true);
        assertThrows(RaftException.class, () -> manager.addWatch(groupId + 100000, "key1".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> manager.addWatch(groupId, "".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> manager.addWatch(groupId, ".key1".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> manager.addWatch(groupId, "key1.".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> manager.addWatch(groupId, "key1..key2".getBytes()));
    }

    private long put(String key, String value) {
        client.put(groupId, key.getBytes(), value.getBytes());
        return client.get(groupId, key.getBytes()).updateIndex;
    }

    @Test
    public void testAddRemoveWatch() {
        init(1000, true);
        String key1 = "testAddRemoveWatch_key1";
        String key2 = "testAddRemoveWatch_key2";
        long idx1 = put(key1, "value1");
        long idx2 = put(key2, "value2");
        manager.addWatch(groupId, key1.getBytes(), key2.getBytes());
        waitForEvents(new PushEvent(idx1, key1, "value1"), new PushEvent(idx2, key2, "value2"));

        // key1 is readd
        manager.addWatch(groupId, key1.getBytes());
        idx1 = put(key1, "value1_2");
        idx2 = put(key2, "value2_2");
        waitForEvents(new PushEvent(idx1, key1, "value1_2"));
        waitForEvents(new PushEvent(idx2, key2, "value2_2"));

        manager.removeWatch(groupId, key1.getBytes());
        client.put(groupId, key1.getBytes(), "value1_3".getBytes());
        idx2 = put(key2, "value2_3");
        waitForEvents(new PushEvent(idx2, key2, "value2_3"));

        manager.removeWatch(groupId, key1.getBytes(), key2.getBytes());
        client.put(groupId, key1.getBytes(), "value1_4".getBytes());
        client.put(groupId, key2.getBytes(), "value2_4".getBytes());
        assertEquals(0, events.size());

        manager.addWatch(groupId, "key3".getBytes());
        waitForEvents(new PushEvent(-1, "key3", null));
    }

    private void waitForEventsByUserPull(PushEvent... expectEvents) {
        ArrayList<PushEvent> expectEventsList = new ArrayList<>();
        for (PushEvent e : expectEvents) {
            if (e != null) {
                expectEventsList.add(e);
            }
        }
        WaitUtil.waitUtil(() -> {
            WatchEvent e = manager.takeEvent();
            if (e == null) {
                return false;
            }
            return checkEvent(expectEventsList, e);
        });
    }

    @Test
    public void testUserPullEvents() {
        init(1000, false);
        String key1 = "testUserPullEvents_key1";
        String key2 = "testUserPullEvents_key2";
        manager.removeListener();
        long idx1 = put(key1, "value1");
        long idx2 = put(key2, "value2");
        manager.addWatch(groupId, key1.getBytes(), key2.getBytes());
        waitForEventsByUserPull(new PushEvent(idx1, key1, "value1"), new PushEvent(idx2, key2, "value2"));
    }

    @Test
    public void testEx1() {
        init(10, true);
        String key1 = "testEx1_key1";
        mockQueryStatusExCount = new AtomicInteger(3);
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));
    }

    @Test
    public void testEx2() {
        init(10, true);
        String key1 = "testEx2_key1";
        String key2 = "testEx2_key2";

        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));

        mockSyncExCount = new AtomicInteger(1);
        manager.addWatch(groupId, key2.getBytes());
        waitForEvents(new PushEvent(-1, key2, null));

        long idx1 = put(key1, "value1");
        long idx2 = put(key2, "value2");
        waitForEvents(new PushEvent(idx1, key1, "value1"));
        waitForEvents(new PushEvent(idx2, key2, "value2"));
    }

    @Test
    public void testSyncRespBizCode() {
        init(10, true);
        String key1 = "testSyncRespBizCode_key1";
        // the first sync resp has error bizCode (as if server is installing snapshot),
        // the watch should be re-registered and event received
        mockSyncBizCodeCount = new AtomicInteger(1);
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));

        long idx = put(key1, "value1");
        waitForEvents(new PushEvent(idx, key1, "value1"));
    }

    @Test
    public void testWatchLost() {
        init(10, true);
        String key1 = "testWatchLost_key1";
        String key2 = "testWatchLost_key2";
        manager.addWatch(groupId, key1.getBytes(), key2.getBytes());
        waitForEvents(new PushEvent(-1, key1, null), new PushEvent(-1, key2, null));

        // heartbeat reports watchCount less than local registered count (partial lost, e.g. install
        // snapshot cleared all watches then a new watch is re-registered), the client should re-register
        int count = syncReqCount.get();
        mockWatchLostCount = new AtomicInteger(1);
        mockWatchLostWatchCount = 1;
        WaitUtil.waitUtil(() -> syncReqCount.get() > count);

        long idx = put(key1, "value1");
        waitForEvents(new PushEvent(idx, key1, "value1"));
    }

    @Test
    public void testHeartbeatServerNotOk() {
        init(10, true);
        String key1 = "testHeartbeatServerNotOk_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));

        // in steady state (needSync=false), heartbeat not-ok should switch server and re-register
        int count = syncReqCount.get();
        mockQueryStatusExCount = new AtomicInteger(1);
        WaitUtil.waitUtil(() -> syncReqCount.get() > count);
    }

    @Test
    public void testClientMembershipChange() throws Exception {
        init(10000, true);
        String key = "testClientMembershipChange";
        raftClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{1});
        manager.pendingQueryOnNode1 = new CompletableFuture<>();
        manager.addWatch(groupId, key.getBytes());
        RpcCallback<KvStatusResp> pending = manager.pendingQueryOnNode1.get(Tick.tick(1000), TimeUnit.MILLISECONDS);

        // Do not wait for the old query (or the heartbeat) to register on the new server.
        raftClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{2});
        waitForEvents(new PushEvent(-1, key, null));
        assertSame(raftClient.getNode(2), manager.lastSyncNode);
        KvStatusResp resp = new KvStatusResp();
        resp.raftServerStatus = new QueryStatusResp();
        resp.raftServerStatus.setInitFinished(true);
        resp.raftServerStatus.setReadyForLocalRead(true);
        resp.raftServerStatus.role = RaftRole.follower.code;
        ReadPacket<KvStatusResp> frame = new ReadPacket<>();
        frame.setBody(resp);
        pending.call(frame, null);
        assertSame(raftClient.getNode(2), raftClient.getGroupInfoManager().getGroup(groupId).readServer);

        // the current server is removed from the list: reset, find node 3 and re-register all watches
        raftClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{3});
        WaitUtil.waitUtil(() -> manager.lastSyncNode == raftClient.getNode(3));
        assertSame(raftClient.getNode(3), raftClient.getGroupInfoManager().getGroup(groupId).readServer);
        assertTrue(manager.lastSyncAll);

        // The current server is still a member: keep it and the cached read server,
        // a new watch is synced incrementally.
        int count = syncReqCount.get();
        raftClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{2, 3});
        assertSame(raftClient.getNode(3), raftClient.getGroupInfoManager().getGroup(groupId).readServer);
        String key2 = key + "_2";
        manager.addWatch(groupId, key2.getBytes());
        WaitUtil.waitUtil(() -> syncReqCount.get() > count);
        assertSame(raftClient.getNode(3), manager.lastSyncNode);
        assertFalse(manager.lastSyncAll);
        waitForEvents(new PushEvent(-1, key2, null));

        raftClient.getGroupInfoManager().removeGroup(groupId);
        WatchNotifyReq oldPush = new WatchNotifyReq(groupId, 3, List.of(new WatchNotify(
                10000, WatchEvent.STATE_VALUE_EXISTS, key.getBytes(), null)));
        assertEquals(KvCodes.REMOVE_ALL_WATCH, manager.processNotify(oldPush).bizCode);
    }

    @Test
    public void testServerEventPush() throws Exception {
        init(10000, true);
        String key1 = "testServerEventPush_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));
        RaftNode current = manager.lastSyncNode;
        assertNotNull(current);

        // group stop push from the current watch server; heartbeat (10s) is far away,
        // so the re-sync is triggered by the event only
        RaftNode switched = waitEventAndSwitch(current,
                new RaftServerEventPush(groupId, current.nodeId, RaftServerEventPush.EVENT_GROUP_STOP));

        // server stop push from the new watch server, all groups on that peer are switched
        waitEventAndSwitch(switched,
                new RaftServerEventPush(0, switched.nodeId, RaftServerEventPush.EVENT_SERVER_STOP));

        WaitUtil.waitUtil(() -> client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader != null);
        int leaderId = client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader.nodeId;
        long idx = server.put(leaderId, key1, "value1");
        waitForEvents(new PushEvent(idx, key1, "value1"));
    }

    private RaftNode waitEventAndSwitch(RaftNode current, RaftServerEventPush event) {
        int respBase = syncRespCount.get();
        // pin deterministic switch target server
        RaftNode target = null;
        for (GroupInfo.Server s : client.getRaftClient().getGroupInfoManager().getGroup(groupId).servers) {
            if (s.node != current) {
                target = s.node;
                break;
            }
        }
        assertNotNull(target);
        mockWatchLostCount = new AtomicInteger(1);
        mockWatchLostWatchCount = 100;
        mockWatchLostOkNodeId = target.nodeId;
        // reject all other candidates (the current server may report a real ok status),
        // so the switch target is deterministic regardless of candidate order
        mockQueryStatusExCount = new AtomicInteger(100);
        manager.onServerEvent(event);
        WaitUtil.waitUtil(() -> syncRespCount.get() > respBase && manager.lastSyncNode != current);
        assertSame(target, manager.lastSyncNode);
        return manager.lastSyncNode;
    }

    @Test
    public void testServerChannelDisconnected() throws Exception {
        init(10000, true);
        String key1 = "testServerChannelDisconnected_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));
        RaftNode current = manager.lastSyncNode;
        assertNotNull(current);

        int respBase = syncRespCount.get();
        // inject one ok status so the switch target server is deterministic
        mockWatchLostCount = new AtomicInteger(1);
        mockWatchLostWatchCount = 100;
        // remove the peer, so the client must switch watch to another server
        client.getRaftClient().getNioClient().removePeer(current.peer).get(5, TimeUnit.SECONDS);
        // heartbeat interval is longer than the wait timeout, so the re-sync is triggered by the
        // disconnect; wait for the response to ensure the new server has registered the watches
        WaitUtil.waitUtil(() -> syncRespCount.get() > respBase && manager.lastSyncNode != current);
        assertNotSame(current, manager.lastSyncNode);

        // the removed peer may be the leader, so put via server side linear task
        WaitUtil.waitUtil(() -> client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader != null);
        int leaderId = client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader.nodeId;
        long idx = server.put(leaderId, key1, "value1");
        waitForEvents(new PushEvent(idx, key1, "value1"));
    }

    @Test
    public void testServerConnectedReattach() throws Exception {
        init(10000, true);
        String key1 = "testServerConnectedReattach_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));
        RaftNode current = manager.lastSyncNode;
        assertNotNull(current);

        // remove the watch server and force all candidates rejected (even if leadership just
        // changed and a candidate has fresh apply state), so the group enters the no-server
        // state (server=null, needSync=true)
        int qBase = queryRespCount.get();
        int respBase = syncRespCount.get();
        mockQueryStatusExCount = new AtomicInteger(2);
        client.getRaftClient().getNioClient().removePeer(current.peer).get(5, TimeUnit.SECONDS);
        WaitUtil.waitUtil(() -> queryRespCount.get() >= qBase + 2);

        mockWatchLostCount = new AtomicInteger(1);
        mockWatchLostWatchCount = 100;
        Peer other = null;
        for (GroupInfo.Server s : client.getRaftClient().getGroupInfoManager().getGroup(groupId).servers) {
            if (s.node != current) {
                other = s.node.peer;
                break;
            }
        }
        assertNotNull(other);
        // reconnect a server to fire the onConnected callback, heartbeat (10s) is far away
        client.getRaftClient().getNioClient().disconnect(other).get(5, TimeUnit.SECONDS);
        client.getRaftClient().getNioClient().connect(other).get(5, TimeUnit.SECONDS);
        WaitUtil.waitUtil(() -> syncRespCount.get() > respBase);

        WaitUtil.waitUtil(() -> client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader != null);
        int leaderId = client.getRaftClient().getGroupInfoManager().getGroup(groupId).leader.nodeId;
        long idx = server.put(leaderId, key1, "value1");
        waitForEvents(new PushEvent(idx, key1, "value1"));
    }

    @Test
    public void testHeartbeatTaskStopAfterRemove() throws Exception {
        init(2, true);
        CountingExecutor countingExecutor = new CountingExecutor();
        raftClient.setExecutor(countingExecutor);
        String key1 = "testHeartbeatTaskStop_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEvents(new PushEvent(-1, key1, null));
        int serverNodeId = manager.lastSyncNode.nodeId;

        // remove the only watch, the group is removed and the heartbeat task must stop
        manager.removeWatch(groupId, key1.getBytes());
        WaitUtil.waitUtil(() -> manager.processNotify(new WatchNotifyReq(groupId, serverNodeId, List.of(new WatchNotify(
                1, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), null)))).bizCode
                == KvCodes.REMOVE_ALL_WATCH);
        int c = countingExecutor.count.get();
        // 5 heartbeat intervals pass, only in-flight tasks and the removal sync callback may land later
        Thread.sleep(Tick.tick(10));
        assertTrue(countingExecutor.count.get() - c <= 2);
    }

    private static class CountingExecutor extends AbstractExecutorService {
        final AtomicInteger count = new AtomicInteger();

        @Override
        public void execute(Runnable command) {
            count.incrementAndGet();
            MockExecutors.ioExecutor().execute(command);
        }

        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return Collections.emptyList();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }
    }

    @Test
    public void testProcessNotify() {
        init(1000, false);
        String key1 = "testProcessNotify_key1";
        WatchNotifyReq req = new WatchNotifyReq(groupId, 1, List.of(new WatchNotify(
                1, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "value1".getBytes())));
        WritePacket p = manager.processNotify(req);
        assertEquals(CmdCodes.SUCCESS, p.respCode);
        assertEquals(KvCodes.REMOVE_ALL_WATCH, p.bizCode);
        assertNull(manager.takeEvent());

        manager.addWatch(groupId, key1.getBytes());
        waitForEventsByUserPull(new PushEvent(-1, key1, null));
        int serverNodeId = manager.lastSyncNode.nodeId;

        req = new WatchNotifyReq(groupId, serverNodeId, List.of(new WatchNotify(
                10000, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "value2".getBytes())));
        p = manager.processNotify(req);
        assertEquals(CmdCodes.SUCCESS, p.respCode);
        assertEquals(KvCodes.SUCCESS, p.bizCode);
        req = new WatchNotifyReq(groupId, serverNodeId, List.of(new WatchNotify(
                10001, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "value3".getBytes())));
        p = manager.processNotify(req);
        assertEquals(CmdCodes.SUCCESS, p.respCode);
        assertEquals(KvCodes.SUCCESS, p.bizCode);

        WatchEvent event = manager.takeEvent();
        assertNotNull(event);
        assertEquals(10001, event.raftIndex);
        assertEquals(WatchEvent.STATE_VALUE_EXISTS, event.state);
        assertEquals(key1, new String(event.key));
        assertEquals("value3", new String(event.value));

        manager.removeWatch(groupId, key1.getBytes());
        long[] raftIndexArr = new long[]{10002};
        WaitUtil.waitUtil(() -> {
            WatchNotifyReq r = new WatchNotifyReq(groupId, serverNodeId, List.of(new WatchNotify(
                    raftIndexArr[0]++, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "valueX".getBytes())));
            WritePacket wp = manager.processNotify(r);
            assertEquals(CmdCodes.SUCCESS, wp.respCode);
            // if removeWatch not sync to server at once (because of busy),
            // the bizCode will be KvCodes.SUCCESS
            return wp.bizCode == KvCodes.REMOVE_ALL_WATCH;
        });
        event = manager.takeEvent();
        assertNull(event);
    }

    @Test
    public void testOldServerPush() {
        init(1000, false);
        String key1 = "testOldServerPush_key1";
        manager.addWatch(groupId, key1.getBytes());
        waitForEventsByUserPull(new PushEvent(-1, key1, null));
        RaftNode current = manager.lastSyncNode;
        assertNotNull(current);
        // the real push goes through KvClientProcessor, lock in the server nodeId assumption
        assertEquals(current.nodeId, manager.lastNotifyNodeId);
        int oldNodeId = 0;
        for (GroupInfo.Server s : client.getRaftClient().getGroupInfoManager().getGroup(groupId).servers) {
            if (s.node != current) {
                oldNodeId = s.node.nodeId;
                break;
            }
        }
        assertTrue(oldNodeId > 0);

        WatchNotifyReq req = new WatchNotifyReq(groupId, current.nodeId, List.of(new WatchNotify(
                10000, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "value1".getBytes())));
        WritePacket p = manager.processNotify(req);
        assertEquals(CmdCodes.SUCCESS, p.respCode);
        assertEquals(KvCodes.SUCCESS, p.bizCode);

        // push from an old server: the event is accepted, then all watches on it are removed
        req = new WatchNotifyReq(groupId, oldNodeId, List.of(new WatchNotify(
                10001, WatchEvent.STATE_VALUE_EXISTS, key1.getBytes(), "value2".getBytes())));
        p = manager.processNotify(req);
        assertEquals(CmdCodes.SUCCESS, p.respCode);
        assertEquals(KvCodes.REMOVE_ALL_WATCH, p.bizCode);
        WatchEvent event = manager.takeEvent();
        assertNotNull(event);
        assertEquals(10001, event.raftIndex);
        assertEquals("value2", new String(event.value));
    }
}
