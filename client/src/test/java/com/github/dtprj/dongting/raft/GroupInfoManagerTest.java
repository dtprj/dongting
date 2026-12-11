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
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.test.Tick;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class GroupInfoManagerTest extends RaftClientTestBase {

    private static final Method CONNECT_TO_LEADER_CALLBACK = initConnectToLeaderCallbackMethod();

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
        assertEquals(3, gi.servers.size());
        assertNotNull(gi.leader);
        assertEquals(2, gi.leader.nodeId);
        assertNull(gi.leaderFuture);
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

        // add same members again - should be no-op
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi2 = client.getGroupInfoManager().getGroup(1);
        // same object, no change
        assertSame(gi1, gi2);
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
        assertEquals(2, gi.servers.size());
        WaitUtil.waitUtil(() -> replacement.getNumberOfDependents() > 0);
        CompletableFuture<GroupInfo> newLookup = client.getGroupInfoManager().fetchReadServer(1);
        QueryStatusResp ready = createStatusResp(1, 2);
        ready.setReadyForLocalRead(true);
        replacement.complete(ready);
        GroupInfo selected = oldLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(selected, newLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertSame(gi.servers, selected.servers);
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
        assertSame(gi.servers, selected.servers);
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

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leaderFuture);
        assertFalse(gi.leaderFuture.isDone());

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

        // leaderFuture should complete exceptionally
        assertTrue(gi.leaderFuture.isCompletedExceptionally());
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
        assertNull(gi.leaderFuture);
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
        assertNull(gi.leaderFuture);
        assertNotNull(gi.lastFindLeaderFailTime);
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
    public void testFindLeaderGroupRemovedDuringFind() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Return a pending future so leader finding is in progress
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leaderFuture);
        assertFalse(gi.leaderFuture.isDone());

        // Remove group while find is in progress
        client.getGroupInfoManager().removeGroup(1);

        // Complete the pending query - this triggers processLeaderQueryResult
        // which finds the group removed
        QueryStatusResp resp = createStatusResp(1, 2);
        pending.complete(resp);

        // The original leaderFuture should complete exceptionally
        assertTrue(gi.leaderFuture.isCompletedExceptionally());
    }

    @Test
    public void testFindLeaderConnectFail() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Use pending query to keep leaderFuture alive, don't complete it
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo firstGi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(firstGi.leaderFuture);
        assertFalse(firstGi.leaderFuture.isDone());

        // Track when the future completes to verify new GroupInfo is published first
        AtomicReference<Boolean> newGiPublishedBeforeFuture = new AtomicReference<>(null);
        firstGi.leaderFuture.whenComplete((result, ex) -> {
            GroupInfo currentGi = client.getGroupInfoManager().getGroup(1);
            newGiPublishedBeforeFuture.set(currentGi != null && currentGi != firstGi);
        });

        // Directly invoke connectToLeaderCallback with failure (no real nioClient.connect)
        invokeConnectToLeaderCallback(client, firstGi, client.getNode(2), new NetException("mock connect fail"));

        assertTrue(firstGi.leaderFuture.isCompletedExceptionally());
        // Verify that a new GroupInfo was published before the future completed
        assertTrue(newGiPublishedBeforeFuture.get());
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
        CompletableFuture<GroupInfo> f = client.groupInfoManager.updateLeaderInfo(1, false);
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
        assertNull(gi.leaderFuture);
        assertNotNull(gi.lastFindLeaderFailTime);

        // Try again quickly - should fast fail due to lastFindFailTime
        CompletableFuture<GroupInfo> f2 = client.groupInfoManager.updateLeaderInfo(1, false);
        assertTrue(f2.isCompletedExceptionally());
    }

    @Test
    public void testGroupUpdateReuseOldLeader() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Add group, leader resolves to node 2
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi1 = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi1.leader);
        assertEquals(2, gi1.leader.nodeId);
        assertNull(gi1.leaderFuture);

        // Update with different members that still include node 2
        // The old leader (node 2) should be reused
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{2, 3});
        GroupInfo gi2 = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi2.leader);
        assertEquals(2, gi2.leader.nodeId);
        // Should not create a new leaderFuture since old leader is still valid
        assertNull(gi2.leaderFuture);
    }

    @Test
    public void testUpdateLeaderInfoReuseFuture() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Use pending futures so leader is not resolved immediately
        CompletableFuture<QueryStatusResp> pending1 = new CompletableFuture<>();
        client.queryResponses.add(pending1);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leaderFuture);
        assertFalse(gi.leaderFuture.isDone());

        int queriesBefore = client.queryCount;

        // Call updateLeaderInfo again - should reuse the existing future
        CompletableFuture<GroupInfo> f = client.groupInfoManager.updateLeaderInfo(1, false);
        assertSame(gi.leaderFuture, f);

        // No new queries yet (the first is still pending)
        assertEquals(queriesBefore, client.queryCount);

        CompletableFuture<QueryStatusResp> pending2 = new CompletableFuture<>();
        client.queryResponses.add(pending2);
        CompletableFuture<GroupInfo> forced = client.getGroupInfoManager().fetchLeader(1);
        pending1.complete(createStatusResp(1, 3));
        assertFalse(f.isDone());
        assertFalse(forced.isDone());

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2});
        pending2.complete(createStatusResp(1, 1));
        GroupInfo current = client.getGroupInfoManager().getGroup(1);
        assertSame(client.getNode(2), current.leader);
        assertSame(current, f.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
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
        cached.readServerRefreshMillis = System.currentTimeMillis() - GroupInfo.READ_SERVER_TTL_MILLIS;
        assertNull(manager.getCachedReadServer(cached));
        manager.refreshReadServer(1, leader);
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

        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leaderFuture);
        assertFalse(gi.leaderFuture.isDone());

        QueryStatusResp status = createStatusResp(1, 2);
        status.role = RaftRole.follower.code;
        status.setGroupReady(false);
        status.setReadyForLocalRead(true);
        client.queryResponses.add(CompletableFuture.completedFuture(status));
        client.queryResponses.add(CompletableFuture.completedFuture(status));
        GroupInfoManagerImpl manager = client.groupInfoManager;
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
        assertNotNull(updated.firstLeaderFailTime);
        assertSame(readServer, updated.readServer);
        assertSame(gi.leaderFuture, updated.leaderFuture);

        pending.complete(createStatusResp(1, 2));

        assertTrue(gi.leaderFuture.isDone());
        assertEquals(2, gi.leaderFuture.join().leader.nodeId);
        assertNull(client.getGroupInfoManager().getGroup(1).leaderFuture);
    }

    @Test
    public void testConnectToLeaderSuccess() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Use pending future for query, don't complete it to avoid real nioClient.connect()
        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        client.queryResponses.add(pending);

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertNotNull(gi.leaderFuture);
        assertFalse(gi.leaderFuture.isDone());

        // Set peer connected and invoke connectToLeaderCallback with success
        client.getNode(2).peer.status = PeerStatus.connected;
        invokeConnectToLeaderCallback(client, gi, client.getNode(2), null);

        assertTrue(gi.leaderFuture.isDone());
        assertFalse(gi.leaderFuture.isCompletedExceptionally());
        GroupInfo resultGi = gi.leaderFuture.join();
        assertEquals(2, resultGi.leader.nodeId);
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

    // ==================== Helper Methods ====================

    private static Method initConnectToLeaderCallbackMethod() {
        try {
            Method method = GroupInfoManagerImpl.class.getDeclaredMethod(
                    "connectToLeaderCallback", GroupInfo.class, RaftNode.class, Throwable.class);
            method.setAccessible(true);
            return method;
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void invokeConnectToLeaderCallback(RaftClient client, GroupInfo gi,
                                                      RaftNode leader, Throwable ex) {
        try {
            CONNECT_TO_LEADER_CALLBACK.invoke(client.getGroupInfoManager(), gi, leader, ex);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }
}
