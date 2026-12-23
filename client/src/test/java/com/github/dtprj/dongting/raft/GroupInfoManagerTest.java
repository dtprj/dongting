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

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.test.Tick;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
public class GroupInfoManagerTest extends RaftClientTestBase {

    private CompletableFuture<GroupInfo> findReadServer(GroupInfo group, RaftNode failed, DtTime deadline) {
        CallbackFuture<GroupInfo> result = new CallbackFuture<>();
        client.groupInfoManager.findReadServer(group, failed, deadline, result);
        return result;
    }

    @Test
    public void testClientAddOrUpdateGroupSameMembers() {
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

        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{3, 2, 1});
        assertSame(gi, client.getGroupInfoManager().getGroup(1));
        assertEquals(1, client.queryCount);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testClientAddOrUpdateGroupDifferentMembers(boolean failLeaderStart) throws Exception {
        AtomicBoolean failNextProbe = new AtomicBoolean();
        RaftException failure = new RaftException("mock probe startup failure");
        client = new TestRaftClient() {
            @Override
            public DtTime createProbeTimeout() {
                if (failNextProbe.getAndSet(false)) {
                    throw failure;
                }
                return super.createProbeTimeout();
            }
        };
        client.start();
        setupNodes();

        GroupInfoManager manager = client.getGroupInfoManager();
        CompletableFuture<QueryStatusResp> oldLeader = new CompletableFuture<>();
        CompletableFuture<QueryStatusResp> oldRead = new CompletableFuture<>();
        client.queryResponses.add(oldLeader);
        client.queryResponses.add(oldRead);
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        assertThrows(RaftException.class, () -> client.clientRemoveNode(3));

        CompletableFuture<GroupInfo> leader = manager.fetchLeader(1);
        CompletableFuture<GroupInfo> oldLookup = manager.fetchReadServer(1);
        if (failLeaderStart) {
            failNextProbe.set(true);
        } else {
            client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        }
        CompletableFuture<QueryStatusResp> replacement = new CompletableFuture<>();
        client.queryResponses.add(replacement);
        manager.addOrUpdateGroup(1, new int[]{1, 2});

        GroupInfo gi = manager.getGroup(1);
        assertEquals(2, gi.serverCount());
        assertEquals(client.queryResponses.size(), client.queryCount);
        oldLeader.complete(createStatusResp(1, 1));
        oldRead.completeExceptionally(new NetTimeoutBeforeSendException("expired"));
        if (failLeaderStart) {
            assertSame(failure, assertThrows(ExecutionException.class,
                    () -> leader.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
            assertNull(gi.leader);
        } else {
            assertSame(gi, leader.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
            assertSame(client.getNode(2), gi.leader);
        }
        CompletableFuture<GroupInfo> newLookup = manager.fetchReadServer(1);
        QueryStatusResp ready = createStatusResp(1, 2);
        ready.setReadyForLocalRead(true);
        replacement.complete(ready);
        GroupInfo selected = oldLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(selected, newLookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertTrue(gi.sameMembership(selected));
        assertNotNull(selected.readServer);
        assertSame(gi.leader, selected.leader);
        assertNotSame(selected.leader, selected.readServer);
        assertSame(selected, manager.getGroup(1));
        // node 1 is still in use, node 3 is no longer referenced by any group
        assertThrows(RaftException.class, () -> client.clientRemoveNode(1));
        client.clientRemoveNode(3);
        assertNull(client.getNode(3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testClientAddOrUpdateGroupReusesPendingReadProbe(boolean oldProbeFirst) throws Exception {
        client = new TestRaftClient();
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

        client.queryResponses.add(new CompletableFuture<>());
        CompletableFuture<GroupInfo> read = client.getGroupInfoManager().fetchReadServer(1);
        assertFalse(read.isDone());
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

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 99})
    public void testFindLeaderSkipsInvalidLeader(int leaderId) {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, leaderId)));
        setupGroupWithLeader();
        assertEquals(2, client.queryCount);
        assertSame(client.getNode(2), client.getGroupInfoManager().getGroup(1).leader);
    }

    @ParameterizedTest
    @ValueSource(ints = {CmdCodes.SUCCESS, CmdCodes.RAFT_GROUP_NOT_FOUND, CmdCodes.RAFT_GROUP_STOPPED,
            CmdCodes.RAFT_GROUP_ERROR, CmdCodes.STOPPING})
    public void testFindLeaderIgnoresStoppedNodeForOneLookup(int code) throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        // Force probe order 1, 2, 3 regardless of shuffle.
        client.getNode(2).peer.connectRetryCount = 1;
        client.getNode(3).peer.connectRetryCount = 2;
        if (code == CmdCodes.SUCCESS) {
            QueryStatusResp stopped = createStatusResp(1, 1);
            stopped.setShouldStop(true);
            client.queryResponses.add(CompletableFuture.completedFuture(stopped));
        } else {
            client.queryResponses.add(CompletableFuture.failedFuture(new NetCodeException(code, "unavailable")));
        }
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 1)));
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 3)));
        setupGroupWithLeader();

        GroupInfoManager manager = client.getGroupInfoManager();
        assertSame(client.getNode(3), manager.getGroup(1).leader);
        assertEquals(3, client.queryCount);
        assertTrue(manager.getGroup(1).server(client.getNode(1)).lastFailureMillis > 0);
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 1)));
        assertSame(client.getNode(1), manager.fetchLeader(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS).leader);
        assertEquals(4, client.queryCount);
    }

    @Test
    public void testLateResponsesAfterGroupRecreated() {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        GroupInfoManagerImpl manager = client.groupInfoManager;
        CompletableFuture<QueryStatusResp> leaderProbe = new CompletableFuture<>();
        CompletableFuture<QueryStatusResp> readProbe = new CompletableFuture<>();
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        client.queryResponses.add(leaderProbe);
        client.queryResponses.add(readProbe);
        setupGroupWithLeader();
        GroupInfo old = manager.getGroup(1);
        manager.fetchLeader(1);
        CompletableFuture<GroupInfo> read = findReadServer(old, client.getNode(2), null);
        assertEquals(3, client.queryCount);
        manager.removeGroup(1);
        setupGroupWithLeader();

        QueryStatusResp late = createStatusResp(1, 1);
        late.setReadyForLocalRead(true);
        leaderProbe.complete(late);
        readProbe.complete(late);
        assertInstanceOf(NoSuchGroupException.class, assertThrows(ExecutionException.class,
                () -> read.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        manager.updateFirstLeaderFailTime(old);
        manager.markReadServerFailed(old, client.getNode(2));
        GroupInfo current = manager.getGroup(1);
        assertSame(client.getNode(2), current.leader);
        assertEquals(0, current.firstFailMillis);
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
    public void testFetchLeaderGroupNotFound() {
        client = new TestRaftClient();
        client.start();

        CompletableFuture<GroupInfo> f = client.getGroupInfoManager().fetchLeader(1);
        assertInstanceOf(NoSuchGroupException.class, assertThrows(ExecutionException.class,
                () -> f.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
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

        CompletableFuture<GroupInfo> f2 = client.groupInfoManager.updateLeaderInfo(gi, false);
        assertTrue(f2.isCompletedExceptionally());
        assertEquals(3, client.queryCount);

        gi.lastFindLeaderFailMillis = Long.MAX_VALUE; // clock moved backwards
        client.groupInfoManager.updateLeaderInfo(gi, false);
        assertEquals(4, client.queryCount);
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
        long firstFailMillis = gi2.firstFailMillis;
        assertTrue(firstFailMillis > 0);
        manager.addOrUpdateGroup(1, new int[]{1, 2, 3});
        assertEquals(firstFailMillis, manager.getGroup(1).firstFailMillis);
        assertEquals(2, client.queryCount);
        CompletableFuture<GroupInfo> lookup = manager.fetchLeader(1);
        manager.updateLeaderFromExtra("leaderId=3;retryable=true".getBytes(StandardCharsets.UTF_8), gi2);
        probe.complete(createStatusResp(1, 1));
        assertSame(client.getNode(1), lookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS).leader);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testUpdateLeaderInfoReuseFuture(boolean membershipChange) throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        CompletableFuture<QueryStatusResp> pending = new CompletableFuture<>();
        CompletableFuture<QueryStatusResp> replacement = new CompletableFuture<>();
        client.queryResponses.add(CompletableFuture.completedFuture(createStatusResp(1, 2)));
        client.queryResponses.add(pending);
        client.queryResponses.add(replacement);

        GroupInfoManagerImpl manager = client.groupInfoManager;
        setupGroupWithLeader();
        CompletableFuture<GroupInfo> forced = manager.fetchLeader(1);
        GroupInfo gi = manager.getGroup(1);
        CompletableFuture<GroupInfo> shared = manager.updateLeaderInfo(gi, true);
        assertFalse(shared.isDone());
        assertTrue(manager.fetchLeader(1).cancel(false));
        assertEquals(2, client.queryCount);
        assertSame(gi, manager.getGroup(1));

        if (membershipChange) {
            manager.addOrUpdateGroup(1, new int[]{1, 2});
        } else {
            assertNull(manager.updateLeaderFromExtra(null, gi));
        }
        GroupInfo updated = manager.getGroup(1);
        assertSame(membershipChange ? gi.leader : null, updated.leader);
        pending.complete(createStatusResp(1, 2));
        assertSame(updated, manager.getGroup(1));
        assertEquals(3, client.queryCount);
        assertSame(shared, manager.updateLeaderInfo(updated, true));
        assertFalse(shared.isDone());
        assertFalse(forced.isDone());

        replacement.complete(createStatusResp(1, 1));
        GroupInfo current = manager.getGroup(1);
        assertSame(client.getNode(1), current.leader);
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
        assertEquals(4, client.queryCount);
        assertSame(selected, manager.getGroup(1));
        assertNotNull(selected.readServer);
        for (GroupInfo.Server server : selected.servers) {
            assertEquals(0, server.lastFailureMillis);
        }
        NetCodeException badRequest = new NetCodeException(CmdCodes.CLIENT_ERROR, "invalid status request");
        client.queryResponses.add(CompletableFuture.failedFuture(badRequest));
        CompletableFuture<GroupInfo> failed = manager.fetchReadServer(1);
        assertEquals(5, client.queryCount);
        assertSame(badRequest, assertThrows(ExecutionException.class,
                () -> failed.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
    }

    @Test
    public void testFetchReadServerOutlivesCallerDeadline() throws Exception {
        client = new TestRaftClient();
        client.getConfig().probeTimeoutMillis = Tick.tick(5);
        client.getNioClient().getConfig().bizThreads = 1;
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
        manager.updateLeaderFromExtra("leaderId=3;retryable=false".getBytes(StandardCharsets.UTF_8), manager.getGroup(1));
        CompletableFuture<GroupInfo> other = findReadServer(manager.getGroup(1), null, null);
        assertTrue(manager.fetchReadServer(1).cancel(false));
        assertEquals(2, client.queryCount);

        // Block the sole biz thread with a public status query's continuation.
        CompletableFuture<QueryStatusResp> query = new CompletableFuture<>();
        client.queryResponses.add(query);
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        client.queryRaftServerStatus(1, 1).thenRun(() -> {
            entered.complete(null);
            release.join();
        });
        GroupInfo selected;
        try {
            client.getNioClient().runInIoThread(() -> query.complete(status));
            entered.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            CompletableFuture<GroupInfo> waiter = findReadServer(manager.getGroup(1), null, new DtTime(1, TimeUnit.MINUTES));
            assertInstanceOf(NetTimeoutException.class,
                    assertThrows(ExecutionException.class, () -> waiter.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
            pending.complete(status);
            selected = other.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
            assertFalse(fetch.isDone());
        } finally {
            release.complete(null);
        }
        assertSame(selected, fetch.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertEquals(3, client.queryCount);
        assertSame(client.getNode(3), selected.leader);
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
        assertSame(leader, findReadServer(group, client.getNode(3), null)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
        GroupInfo cached = manager.getGroup(1);
        cached.readCache.readRefreshMillis = System.currentTimeMillis() - GroupInfoManagerImpl.READ_SERVER_TTL_MILLIS;
        assertNull(manager.getCachedReadServer(cached));
        manager.refreshReadServer(cached, leader);
        assertSame(leader, manager.getCachedReadServer(cached));
        int queries = client.queryCount;
        assertThrows(ExecutionException.class, () -> findReadServer(group, leader, null)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertEquals(queries, client.queryCount);
        assertNotNull(manager.fetchReadServer(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
        assertNotSame(leader, manager.fetchReadServer(2)
                .get(Tick.tick(1000), TimeUnit.MILLISECONDS).readServer);
    }

    @Test
    public void testReadLookupDoesNotRepeatFailureAfterMembershipChange() throws Exception {
        client = new TestRaftClient();
        client.start();
        setupNodes();
        QueryStatusResp ready = createStatusResp(1, 1);
        ready.setReadyForLocalRead(true);
        CompletableFuture<QueryStatusResp> probe2 = new CompletableFuture<>();
        client.queryResponses.add(CompletableFuture.completedFuture(ready));
        client.queryResponses.add(probe2);
        client.queryResponses.add(CompletableFuture.completedFuture(ready));

        GroupInfoManagerImpl manager = client.groupInfoManager;
        manager.addOrUpdateGroup(1, new int[]{1, 2});
        RaftNode node1 = client.getNode(1);
        CompletableFuture<GroupInfo> lookup = findReadServer(manager.getGroup(1), node1, null);
        assertTrue(manager.getGroup(1).server(node1).lastFailureMillis > 0);

        manager.addOrUpdateGroup(1, new int[]{1});
        GroupInfo selected = manager.fetchReadServer(1).get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(node1, selected.readServer);
        // Even after the penalty expires, the original lookup must still exclude node 1.
        selected.readCache.lastFailureMillis = 1;
        probe2.complete(ready);
        assertInstanceOf(RaftException.class, assertThrows(ExecutionException.class,
                () -> lookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS)).getCause());
        assertEquals(3, client.queryCount);
        assertSame(node1, manager.getCachedReadServer(manager.getGroup(1)));
        assertEquals(1, selected.readCache.lastFailureMillis);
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
        CompletableFuture<GroupInfo> lookup = manager.fetchLeader(1);
        GroupInfo gi = manager.getGroup(1);
        manager.updateFirstLeaderFailTime(before);
        assertEquals(0, gi.firstFailMillis);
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
        assertTrue(updated.firstFailMillis > 0);
        assertSame(readServer, updated.readServer);
        CompletableFuture<GroupInfo> joined = manager.updateLeaderInfo(updated, false);

        pending.complete(createStatusResp(1, 2));
        GroupInfo result = lookup.get(Tick.tick(1000), TimeUnit.MILLISECONDS);
        assertSame(result, joined.get(Tick.tick(1000), TimeUnit.MILLISECONDS));
        assertEquals(2, result.leader.nodeId);
        manager.updateFirstLeaderFailTime(gi);
        assertEquals(0, result.firstFailMillis);
    }

    @Test
    public void testFindLeaderQueryThrowException() {
        client = new TestRaftClient();
        client.start();
        setupNodes();

        // Node 2's query throws, but another node can still recommend it.
        client.getNode(1).peer.connectRetryCount = 1;
        client.getNode(3).peer.connectRetryCount = 1;
        client.queryResponses.add(null);
        setupGroupWithLeader();

        GroupInfo gi = client.getGroupInfoManager().getGroup(1);
        assertEquals(2, client.queryCount);
        assertSame(client.getNode(2), gi.leader);
        assertTrue(gi.server(gi.leader).lastFailureMillis > 0);
    }

}
