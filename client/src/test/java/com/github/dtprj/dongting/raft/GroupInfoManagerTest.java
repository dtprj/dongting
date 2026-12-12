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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetPermitException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class GroupInfoManagerTest extends RaftClientTestBase {

    // ==================== Group Management (7 tests) ====================

    @Test
    public void testClientAddOrUpdateGroupNew() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi);
        assertEquals(1, gi.groupId);
        assertEquals(3, gi.serverCount());
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
        assertNull(gi.state.leaderLookup);
        assertTrue(client.queryCount >= 1);
    }

    @Test
    public void testClientAddOrUpdateGroupSameMembers() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi1 = client.getGroupInfoManager().getGroup(1);
        // first query resolves leader to node 2
        assertNotNull(gi1.leader);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{3, 2, 1});
        assertSame(gi1, client.getGroupInfoManager().getGroup(1));
    }

    @Test
    public void testClientAddOrUpdateGroupDifferentMembers() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        // nodes referenced by the group can not be removed
        assertThrows(RaftException.class, () -> client.clientRemoveNode(3));

        CompletableFuture<GroupInfo> oldLookup = client.getGroupInfoManager().fetchReadServer(1);
        WaitUtil.waitUtil(() -> pending.getNumberOfDependents() > 0);
        CompletableFuture<QueryStatusResp> replacement = new CompletableFuture<>();
        client.queryResponses.add(replacement);

        // update with different members - remove node 3, add no one (just 1,2)
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(2, gi.serverCount());
        WaitUtil.waitUtil(() -> replacement.getNumberOfDependents() > 0);
        CompletableFuture<GroupInfo> newLookup = client.getGroupInfoManager().fetchReadServer(1);
        QueryStatusResp ready = createStatusResp(1, 2);
        ready.setReadyForLocalRead(true);
        replacement.complete(ready);
        GroupInfo selected = oldLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(selected, newLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertTrue(gi.sameMembership(selected));
        assertNotNull(selected.readServer);
        pending.completeExceptionally(new NetTimeoutBeforeSendException("expired"));
        assertSame(selected, client.getGroupInfoManager().getGroup(1));
        // node 1 is still in use, node 3 is no longer referenced by any group
        assertThrows(RaftException.class, () -> client.clientRemoveNode(1));
        client.clientRemoveNode(3);
        assertNull(client.getNode(3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testClientAddOrUpdateGroupReusesPendingReadProbe(boolean oldProbeFirst) throws Exception {
        client = new TestRaftClient() {
            @Override
            public void executeInBizExecutor(Runnable task) {
                task.run();
            }
        };
        client.start();
        setupNodes();
        client.clientAddNode("4,127.0.0.1:40004");
        client.getNode(4).peer.status = PeerStatus.connected;

        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        CompletableFuture<GroupInfo> oldLookup = client.getGroupInfoManager().fetchReadServer(1);
        CompletableFuture<QueryStatusResp> replacement = new CompletableFuture<>();
        client.queryResponses.add(replacement);
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3, 4});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        CompletableFuture<GroupInfo> newLookup = client.getGroupInfoManager().fetchReadServer(1);
        assertEquals(3, client.queryCount);

        QueryStatusResp ready = createStatusResp(1, 2);
        ready.setReadyForLocalRead(true);
        (oldProbeFirst ? pending : replacement).complete(ready);
        GroupInfo selected = oldLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(selected, newLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertTrue(gi.sameMembership(selected));
        assertSame(selected, client.getGroupInfoManager().getGroup(1));
        assertTrue(selected.contains(selected.readServer));

        (oldProbeFirst ? replacement : pending).complete(createStatusResp(1, 2));
        assertEquals(3, client.queryCount);
        assertSame(selected, client.getGroupInfoManager().getGroup(1));
        for (GroupInfo.Server server : selected.servers) {
            assertEquals(0, server.lastFailureMillis);
        }
    }

    @Test
    public void testClientAddOrUpdateGroupNodeNotExist() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        assertThrows(RaftException.class, () ->
                client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 4}));
    }

    @Test
    public void testClientAddOrUpdateGroupEmptyServers() {
        client = new TestRaftClient();
        client.start();
        assertThrows(IllegalArgumentException.class, () ->
                client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{}));
    }

    @Test
    public void testClientAddOrUpdateGroupDuplicateServerId() {
        client = new TestRaftClient();
        client.start();
        assertThrows(IllegalArgumentException.class, () ->
                client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 1}));
    }

    @Test
    public void testClientRemoveGroup() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Use pending query so leaderFuture stays alive
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        // nodes referenced by the group can not be removed
        assertThrows(RaftException.class, () -> client.clientRemoveNode(1));

        CompletableFuture<GroupInfo> leader = client.getGroupInfoManager().fetchLeader(1);
        assertFalse(leader.isDone());

        CompletableFuture<QueryStatusResp> readProbe = new CompletableFuture<>();
        client.queryResponses.add(readProbe);
        CompletableFuture<GroupInfo> read = client.getGroupInfoManager().fetchReadServer(1);
        WaitUtil.waitUtil(() -> readProbe.getNumberOfDependents() > 0);
        client.getGroupInfoManager().removeGroup(1);
        assertInstanceOf(NoSuchGroupException.class, assertThrows(ExecutionException.class,
                () -> read.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        assertNull(client.getGroupInfoManager().getGroup(1));
        // nodes are no longer referenced by any group
        client.clientRemoveNode(1, 2, 3);
        assertNull(client.getNode(1));
        assertNull(client.getNode(2));
        assertNull(client.getNode(3));

        assertInstanceOf(NoSuchGroupException.class, assertThrows(ExecutionException.class,
                () -> leader.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
    }

    // ==================== Leader Finding (10 tests) ====================

    @Test
    public void testFindLeaderSyncResponse() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // default queryRaftServerStatus returns leaderId=2
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
        assertNull(gi.state.leaderLookup);
        assertTrue(client.queryCount >= 1);
    }

    @Test
    public void testFindLeaderAllNodesFail() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // All queries fail
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail1")));
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail2")));
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail3")));

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        // After all queries fail, the group info records the find fail time
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNull(gi.leader);
        assertNull(gi.state.leaderLookup);
        assertNotNull(gi.state.lastFindLeaderFailTime);
    }

    @Test
    public void testFindLeaderLeaderIdNegative() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // First returns negative leaderId, second returns valid
        QueryStatusResp resp1 = createStatusResp(1, -1);
        client.queryResponses.add(CompletableFuture.completedFuture(resp1));
        // default response (leaderId=2) will be used for subsequent queries

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
    }

    @Test
    public void testFindLeaderLeaderIdZero() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // First returns 0 (no leader), second returns valid
        QueryStatusResp resp1 = createStatusResp(1, 0);
        client.queryResponses.add(CompletableFuture.completedFuture(resp1));

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
    }

    @Test
    public void testFindLeaderNotInGroup() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // First returns leaderId=99 (not in group), second returns valid
        QueryStatusResp resp1 = createStatusResp(1, 99);
        client.queryResponses.add(CompletableFuture.completedFuture(resp1));

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
    }

    @Test
    public void testLateResponsesAfterGroupRecreated() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        GroupInfoManagerImpl manager = client.groupInfoManager;
        CompletableFuture<QueryStatusResp> leaderProbe = new CompletableFuture<>();
        CompletableFuture<QueryStatusResp> readProbe = new CompletableFuture<>();
        client.queryResponses.add(leaderProbe);
        client.queryResponses.add(readProbe);
        setupGroupWithLeader();
        GroupInfo old = manager.getGroup(1);
        CompletableFuture<GroupInfo> read = manager.findReadServerAfterFailure(old, client.getNode(2));
        WaitUtil.waitUtil(() -> readProbe.getNumberOfDependents() > 0);
        manager.removeGroup(1);
        setupGroupWithLeader();

        QueryStatusResp late = createStatusResp(1, 1);
        late.setReadyForLocalRead(true);
        leaderProbe.complete(late);
        readProbe.complete(late);
        assertInstanceOf(NoSuchGroupException.class, assertThrows(ExecutionException.class,
                () -> read.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        manager.markReadServerFailed(old, client.getNode(2));
        GroupInfo current = manager.getGroup(1);
        assertSame(client.getNode(2), current.leader);
        assertNull(current.readServer);
        assertEquals(0, current.server(current.leader).lastFailureMillis);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testConnectToLeader(boolean success) throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        CompletableFuture<Void> connect = new CompletableFuture<>();
        NioClient nioClient = new NioClient(new NioClientConfig()) {
            @Override
            public CompletableFuture<Void> connect(Peer peer) {
                return connect;
            }
        };
        ReentrantLock lock = new ReentrantLock();
        GroupInfoManagerImpl manager = new GroupInfoManagerImpl(client, nioClient, lock);
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        RaftNode leader = client.getNode(2);
        leader.peer.status = PeerStatus.not_connect;
        NetException failure = new NetException("mock connect fail");
        CompletableFuture<Void> checked = manager.fetchLeader(1).handle((result, ex) -> {
            assertFalse(lock.isHeldByCurrentThread());
            GroupInfo current = manager.getGroup(1);
            assertNull(current.state.leaderLookup);
            if (success) {
                assertNull(ex);
                assertSame(current, result);
                assertSame(leader, current.leader);
            } else {
                assertSame(failure, assertInstanceOf(RaftException.class, ex).getCause());
                assertNull(current.leader);
                assertTrue(current.server(leader).lastFailureMillis > 0);
            }
            return null;
        });
        if (success) {
            leader.peer.status = PeerStatus.connected;
            connect.complete(null);
        } else {
            connect.completeExceptionally(failure);
        }
        checked.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
    }

    @Test
    public void testFetchLeader() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        CompletableFuture<GroupInfo> f = client.getGroupInfoManager().fetchLeader(1);
        RaftNode leader = f.get(Tick.tick(3000), TimeUnit.MILLISECONDS).leader;
        assertNotNull(leader);
        assertEquals(2, leader.nodeId);
    }

    @Test
    public void testFetchLeaderGroupNotFound() {
        client = new TestRaftClient();
        client.start();

        CompletableFuture<GroupInfo> f = client.getGroupInfoManager().fetchLeader(1);
        assertTrue(f.isCompletedExceptionally());
    }

    @Test
    public void testUpdateLeaderInfoAlreadyKnown() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leader);
        int queriesBefore = client.queryCount;

        // updateLeaderInfo with force=false should return immediately since leader is known
        CompletableFuture<GroupInfo> f = client.groupInfoManager.updateLeaderInfo(gi, false);
        assertTrue(f.isDone());
        assertFalse(f.isCompletedExceptionally());
        // No new queries should have been made
        assertEquals(queriesBefore, client.queryCount);
    }

    // ==================== Additional Scenarios (6 tests) ====================

    @Test
    public void testFindLeaderFastFail() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // All queries fail
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail1")));
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail2")));
        client.queryResponses.add(CompletableFuture.failedFuture(new RaftException("fail3")));

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNull(gi.leader);
        assertNull(gi.state.leaderLookup);
        assertNotNull(gi.state.lastFindLeaderFailTime);

        // Try again quickly - should fast fail due to lastFindFailTime
        CompletableFuture<GroupInfo> f2 = client.groupInfoManager.updateLeaderInfo(gi, false);
        assertTrue(f2.isCompletedExceptionally());
    }

    @Test
    public void testGroupUpdateReuseOldLeader() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        GroupInfoManagerImpl manager = client.groupInfoManager;
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        CompletableFuture<QueryStatusResp> probe = new CompletableFuture<>();
        client.queryResponses.add(probe);

        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi1 = manager.getGroup(1);
        assertSame(client.getNode(2), gi1.leader);

        manager.addOrUpdateGroup(1, new int[]{2, 3});
        GroupInfo gi2 = manager.getGroup(1);
        assertFalse(gi1.sameMembership(gi2));
        assertSame(client.getNode(1), gi1.serverAt(0));
        assertNull(gi2.findNode(1));
        assertSame(gi1.leader, gi2.leader);
        assertSame(gi1.server(gi1.leader), gi2.server(gi2.leader));
        assertEquals(1, client.queryCount);

        // Feedback still applies until a membership update starts a new lookup.
        manager.updateFirstLeaderFailTime(gi1);
        long firstFailMillis = gi2.route.firstFailMillis;
        assertTrue(firstFailMillis > 0);
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        assertEquals(firstFailMillis, manager.getGroup(1).route.firstFailMillis);
        assertEquals(2, client.queryCount);
        CompletableFuture<GroupInfo> lookup = manager.fetchLeader(1);
        manager.updateLeaderFromExtra(new byte[]{'3'}, gi2);
        probe.complete(createStatusResp(1, 1));
        assertSame(client.getNode(1), lookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS).leader);
    }

    @Test
    public void testUpdateLeaderInfoReuseFuture() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        CompletableFuture<QueryStatusResp> replacement = new CompletableFuture<>();
        client.queryResponses.add(pending);
        client.queryResponses.add(replacement);

        GroupInfoManagerImpl manager = client.groupInfoManager;
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = manager.getGroup(1);
        CompletableFuture<GroupInfo> shared = manager.updateLeaderInfo(gi, false);
        assertFalse(shared.isDone());
        CompletableFuture<GroupInfo> forced = manager.fetchLeader(1);
        assertTrue(manager.fetchLeader(1).cancel(false));
        assertEquals(1, client.queryCount);
        assertSame(gi, manager.getGroup(1));

        // Only a membership change restarts the probe, keeping the same waiters.
        manager.addOrUpdateGroup(1, new int[]{1, 2});
        assertEquals(2, client.queryCount);
        pending.complete(createStatusResp(1, 1));
        assertSame(shared, manager.updateLeaderInfo(manager.getGroup(1), false));
        assertFalse(shared.isDone());
        assertFalse(forced.isDone());

        replacement.complete(createStatusResp(1, 2));
        GroupInfo current = manager.getGroup(1);
        assertSame(client.getNode(2), current.leader);
        assertSame(current, shared.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertSame(current, forced.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
    }

    @Test
    public void testProbeTimeoutBeforeSendTriesNextCandidate() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        QueryStatusResp ready = createStatusResp(1, 2);
        ready.setReadyForLocalRead(true);
        CompletableFuture<QueryStatusResp> expired = CompletableFuture.failedFuture(new NetTimeoutBeforeSendException("expired"));
        client.queryResponses.add(expired);
        client.queryResponses.add(CompletableFuture.completedFuture(ready));
        client.queryResponses.add(expired);
        client.queryResponses.add(CompletableFuture.completedFuture(ready));
        setupGroupWithLeader();

        GroupInfoManagerImpl manager = client.groupInfoManager;
        assertSame(client.getNode(2), manager.getGroup(1).leader);
        GroupInfo selected = manager.fetchReadServer(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertNotNull(selected.readServer);
        for (GroupInfo.Server server : selected.servers) {
            assertEquals(0, server.lastFailureMillis);
        }
        NetPermitException noPermit = new NetPermitException("no permit");
        client.queryResponses.add(CompletableFuture.failedFuture(noPermit));
        assertSame(noPermit, assertThrows(ExecutionException.class,
                () -> manager.fetchReadServer(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        assertEquals(5, client.queryCount);
    }

    @Test
    public void testFetchReadServerOutlivesCallerDeadline() throws Exception {
        client = new TestRaftClient();
        client.getConfig().probeTimeoutMillis = Tick.tick(5);
        client.start();
        setupNodes();
        QueryStatusResp status = createStatusResp(1, 2);
        status.setReadyForLocalRead(true);
        client.queryResponses.add(CompletableFuture.completedFuture(status));
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);
        setupGroupWithLeader();

        GroupInfoManagerImpl manager = client.groupInfoManager;
        CompletableFuture<GroupInfo> fetch = manager.fetchReadServer(1);
        manager.updateFirstLeaderFailTime(manager.getGroup(1));
        CompletableFuture<GroupInfo> waiter = manager.fetchReadServer(manager.getGroup(1), new DtTime(1, TimeUnit.MINUTES));
        assertInstanceOf(NetTimeoutException.class,
                assertThrows(ExecutionException.class, () -> waiter.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        manager.fetchReadServer(1).cancel(false);
        pending.complete(status);
        GroupInfo selected = fetch.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertEquals(2, client.queryCount);
        assertSame(selected.readServer, manager.getCachedReadServer(manager.getGroup(1)));
    }

    @Test
    public void testReadServerFailuresArePerMemberAndGroup() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        setupGroupWithLeader();
        client.getGroupInfoManager().addOrUpdateGroup(2, new int[]{1, 2, 3});
        GroupInfo group = client.getGroupInfoManager().getGroup(1);
        GroupInfoManagerImpl manager = client.groupInfoManager;
        manager.markReadServerFailed(group, client.getNode(1));
        manager.addOrUpdateGroup(1, new int[]{1, 2});

        RaftNode leader = client.getNode(2);
        assertSame(leader, manager.findReadServerAfterFailure(group, client.getNode(3))
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
        GroupInfo cached = manager.getGroup(1);
        cached.readCache.readRefreshMillis = System.currentTimeMillis() - GroupInfoManagerImpl.READ_SERVER_TTL_MILLIS;
        assertNull(manager.getCachedReadServer(cached));
        manager.refreshReadServer(cached, leader);
        assertSame(leader, manager.getCachedReadServer(cached));
        int queries = client.queryCount;
        assertThrows(ExecutionException.class, () -> manager.findReadServerAfterFailure(group, leader)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertEquals(queries, client.queryCount);
        assertNotNull(manager.fetchReadServer(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
        assertNotSame(leader, manager.fetchReadServer(2)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
    }

    @Test
    public void testUpdateFirstLeaderFailTimeDuringFindLeader() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);
        setupGroupWithLeader();

        GroupInfoManagerImpl manager = client.groupInfoManager;
        GroupInfo before = manager.getGroup(1);
        CompletableFuture<GroupInfo> lookup = manager.updateLeaderInfo(before, true);
        GroupInfo gi = manager.getGroup(1);
        manager.updateFirstLeaderFailTime(before);
        assertEquals(0, gi.route.firstFailMillis);
        assertFalse(lookup.isDone());

        QueryStatusResp status = createStatusResp(1, 2);
        status.role = RaftRole.follower.code;
        status.setGroupReady(false);
        status.setReadyForLocalRead(true);
        client.queryResponses.add(CompletableFuture.completedFuture(status));
        client.queryResponses.add(CompletableFuture.completedFuture(status));
        RaftNode readServer = manager.fetchReadServer(1)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer;
        assertNotNull(readServer);
        assertNull(gi.readServer);
        assertSame(readServer, client.getGroupInfoManager().getGroup(1).readServer);
        assertSame(readServer, manager.fetchReadServer(1)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);

        // The request predates the read-server update but still refers to the same leader lookup.
        manager.updateFirstLeaderFailTime(gi);
        GroupInfo updated = client.getGroupInfoManager().getGroup(1);
        assertNotSame(gi, updated);
        assertTrue(updated.route.firstFailMillis > 0);
        assertSame(readServer, updated.readServer);
        assertSame(lookup, manager.updateLeaderInfo(updated, false));

        pending.complete(createStatusResp(1, 2));
        GroupInfo result = lookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertEquals(2, result.leader.nodeId);
        manager.updateFirstLeaderFailTime(gi);
        assertEquals(0, result.route.firstFailMillis);
    }

    @Test
    public void testFindLeaderQueryThrowException() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // First query throws synchronously, second returns valid result
        client.queryResponses.add(null); // marker to throw
        // default response returns leaderId=2

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        // Should eventually find leader despite the synchronous exception
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
    }

}
