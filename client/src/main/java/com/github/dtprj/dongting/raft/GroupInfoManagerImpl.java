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
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.raft.GroupState.Server;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Manages the client's groups and finds leaders and read servers.
 *
 * @author huangli
 */
public final class GroupInfoManagerImpl implements GroupInfoManager {
    private static final DtLog log = DtLogs.getLogger(GroupInfoManager.class);
    static final long READ_SERVER_TTL_MILLIS = 15_000;

    private final RaftClient client;
    private final NioClient nioClient;
    private final ReentrantLock lock;
    private final ConcurrentHashMap<Integer, GroupState> groups = new ConcurrentHashMap<>();

    GroupInfoManagerImpl(RaftClient client, NioClient nioClient, ReentrantLock lock) {
        this.client = client;
        this.nioClient = nioClient;
        this.lock = lock;
    }

    @Override
    public GroupInfo getGroup(Integer groupId) {
        GroupState state = groups.get(groupId);
        return state == null ? null : state.info;
    }

    @Override
    public void addOrUpdateGroup(int groupId, int[] serverIds) throws NetException {
        Objects.requireNonNull(serverIds);
        DtUtil.checkPositive(groupId, "groupId");
        int len = serverIds.length;
        if (len == 0) {
            throw new IllegalArgumentException("servers is empty");
        }
        for (int i = 0; i < len; i++) {
            DtUtil.checkPositive(serverIds[i], "serverIds");
            for (int j = i + 1; j < len; j++) {
                if (serverIds[i] == serverIds[j]) {
                    throw new IllegalArgumentException("duplicated server id: " + serverIds[i]);
                }
            }
        }
        client.checkStatus();
        log.info("add or update group {}, serverIds={}", groupId, Arrays.toString(serverIds));
        lock.lock();
        try {
            addOrUpdateGroupInLock(groupId, serverIds);
        } finally {
            lock.unlock();
        }
    }

    private void addOrUpdateGroupInLock(int groupId, int[] serverIds) {
        GroupState state = groups.get(groupId);
        GroupInfo old = state == null ? null : state.info;
        if (old != null && sameMembers(old, serverIds)) {
            return;
        }
        List<RaftNode> nodes = new ArrayList<>(serverIds.length);
        for (int id : serverIds) {
            RaftNode node = client.allNodes.get(id);
            if (node == null) {
                throw new RaftException("node " + id + " not exist");
            }
            nodes.add(node);
        }
        for (RaftNode node : nodes) {
            if (node.peer.status == PeerStatus.not_connect) {
                nioClient.connect(node.peer);
            }
        }

        if (state == null) {
            state = new GroupState(groupId);
        }
        ReadServerLookup readLookup;
        synchronized (state) {
            state.replaceServers(nodes);
            readLookup = state.readLookup;
        }
        if (old == null) {
            groups.put(groupId, state);
        } else {
            client.fireGroupChanged(groupId);
        }
        if (state.leaderLookup != null || !state.info.route.isHealthy()) {
            startLeaderLookup(state);
        }
        if (readLookup != null) {
            readLookup.start(state.info);
        }
    }

    private static boolean sameMembers(GroupInfo group, int[] ids) {
        if (group.servers.size() != ids.length) {
            return false;
        }
        for (int id : ids) {
            if (group.findNode(id) == null) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void removeGroup(int groupId) {
        client.checkStatus();
        lock.lock();
        try {
            GroupState state = groups.remove(groupId);
            if (state == null) {
                return;
            }
            ReadServerLookup readLookup;
            synchronized (state) {
                state.info = null;
                readLookup = state.readLookup;
            }
            if (readLookup != null) {
                readLookup.fail(new NoSuchGroupException(groupId));
            }
            if (state.leaderLookup != null) {
                completeLeaderLookup(state, new NoSuchGroupException(groupId));
            }
            client.fireGroupChanged(groupId);
        } finally {
            lock.unlock();
        }
    }

    boolean isNodeInUseInLock(int nodeId) {
        for (GroupState state : groups.values()) {
            if (state.info.findNode(nodeId) != null) {
                return true;
            }
        }
        return false;
    }

    public RaftNode getCachedReadServer(GroupInfo group) {
        RaftNode node = group.readServer;
        if (node == null || node.peer.status != PeerStatus.connected) {
            return null;
        }
        long age = System.currentTimeMillis() - group.readCache.readRefreshMillis;
        return age >= 0 && age < READ_SERVER_TTL_MILLIS ? node : null;
    }

    @Override
    public CompletableFuture<GroupInfo> fetchReadServer(int groupId) {
        client.checkStatus();
        GroupInfo group = getGroup(groupId);
        return group == null ? DtUtil.failedFuture(new NoSuchGroupException(groupId)) : fetchReadServer(group, null);
    }

    public CompletableFuture<GroupInfo> fetchReadServer(GroupInfo group, DtTime deadline) {
        CompletableFuture<GroupInfo> lookup = sharedReadLookup(group.state);
        return deadline == null ? RaftClient.copyLookup(lookup) : client.awaitLookup(lookup, deadline,
                () -> new NetTimeoutException("timeout selecting read replica for group " + group.groupId));
    }

    /** Finds a readable node other than the failed one. */
    public CompletableFuture<GroupInfo> findReadServerAfterFailure(GroupInfo group, RaftNode failed) {
        ReadServerLookup lookup = new ReadServerLookup(group.state, Objects.requireNonNull(failed));
        lookup.start(group);
        return lookup.result;
    }

    private CompletableFuture<GroupInfo> sharedReadLookup(GroupState state) {
        GroupInfo group;
        ReadServerLookup lookup;
        // Watch callers hold the watch lock. Never take the raft lock inside this monitor.
        synchronized (state) {
            group = state.info;
            if (group == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(state.groupId));
            }
            if (state.readLookup != null) {
                return state.readLookup.result;
            }
            lookup = new ReadServerLookup(state, null);
            state.readLookup = lookup;
        }
        lookup.start(group);
        return lookup.result;
    }

    private static long recentFailure(Server server, long now) {
        long age = now - server.lastFailureMillis;
        return age >= 0 && age < 60_000 ? server.lastFailureMillis : 0;
    }

    private List<Server> orderedCandidates(GroupInfo gi, boolean forRead) {
        List<Server> candidates = new ArrayList<>(gi.state.members);
        Collections.shuffle(candidates);
        long now = System.currentTimeMillis();
        Comparator<Server> order = Comparator.comparingLong(s -> recentFailure(s, now));
        order = order.thenComparingInt(s -> s.node.peer.status == PeerStatus.connected ? 0 : 1)
                .thenComparingInt(s -> s.node.peer.connectRetryCount);
        if (forRead) {
            order = order.thenComparingInt(s -> s.node == gi.leader ? 1 : 0)
                    .thenComparingInt(s -> s.node == gi.readServer ? 0 : 1);
        }
        candidates.sort(order);
        return candidates;
    }

    final class ReadServerLookup {
        private final GroupState state;
        private final int groupId;
        private final RaftNode failed;
        private final CompletableFuture<GroupInfo> result = new CompletableFuture<>();
        private boolean finished; // guarded by the raft lock

        ReadServerLookup(GroupState state, RaftNode failed) {
            this.state = state;
            this.groupId = state.groupId;
            this.failed = failed;
        }

        void start(GroupInfo group) {
            client.executeInBizExecutor(() -> runInLock(current -> {
                if (failed != null || current.servers == group.servers) {
                    probeMembers(current);
                }
            }));
        }

        private void runInLock(Consumer<GroupInfo> step) {
            lock.lock();
            try {
                if (finished) {
                    return;
                }
                GroupInfo current = state.info;
                if (current == null) {
                    fail(new NoSuchGroupException(groupId));
                } else {
                    step.accept(current);
                }
            } catch (Throwable e) {
                log.error("find read server failed, groupId={}", groupId, e);
                fail(e);
            } finally {
                lock.unlock();
            }
        }

        private void probeMembers(GroupInfo current) {
            List<Server> candidates = orderedCandidates(current, true);
            if (failed != null) {
                state.markReadServerFailed(failed);
                long now = System.currentTimeMillis();
                candidates.removeIf(s -> s.node == failed || recentFailure(s, now) != 0);
            }
            probeNext(current, candidates.iterator());
        }

        private void probeNext(GroupInfo group, Iterator<Server> candidates) {
            if (!candidates.hasNext()) {
                fail(new RaftException("no readable replica for group " + groupId));
                return;
            }
            Server server = candidates.next();
            CompletableFuture<QueryStatusResp> f;
            try {
                f = client.queryRaftServerStatus(server.node, groupId, client.createProbeTimeout());
            } catch (Exception e) {
                f = DtUtil.failedFuture(e);
            }
            f.whenCompleteAsync((resp, ex) -> runInLock(current -> onResponse(current, group, candidates, server, resp, ex)),
                    client::executeInBizExecutor);
        }

        private void onResponse(GroupInfo current, GroupInfo group, Iterator<Server> candidates, Server server,
                                QueryStatusResp resp, Throwable ex) {
            RaftNode node = server.node;
            boolean sameMembers = current.servers == group.servers;
            // A ready reply already in flight is useful if the node is still a member.
            if (ex == null && resp != null && resp.isReadyForLocalRead()) {
                Server member = sameMembers ? server : state.server(node);
                if (member != null) {
                    GroupInfo selected = state.cacheReadServer(member);
                    finish(() -> result.complete(selected));
                    return;
                }
            }
            Throwable cause = ex == null ? null : DtUtil.rootCause(ex);
            boolean expired = cause instanceof NetTimeoutBeforeSendException;
            boolean clientError = !expired && RaftClient.isClientRpcError(cause);
            if (!expired && !clientError) {
                state.markReadServerFailed(node);
            }
            if (!sameMembers) {
                if (failed != null) {
                    probeMembers(current);
                }
                return; // Membership updates already restart shared lookups.
            }
            if (clientError) {
                fail(cause);
                return;
            }
            if (ex != null) {
                log.warn("query read server {} for group {} failed: {}", node, groupId, ex.toString());
            } else if (resp != null) {
                log.info("read server {} for group {} not ready: shouldStop={}, fatalError={}, finished={}, "
                                + "installSnapshot={}, role={}, initFinished={}, initFailed={}, "
                                + "lastApplyTimeToNowMillis={}, applyLagMillis={}",
                        node, groupId, resp.isShouldStop(), resp.isFatalError(), resp.isFinished(),
                        resp.isInstallSnapshot(), resp.role, resp.isInitFinished(), resp.isInitFailed(),
                        resp.lastApplyTimeToNowMillis, resp.applyLagMillis);
            } else {
                log.info("read server {} for group {} status unavailable", node, groupId);
            }
            probeNext(current, candidates);
        }

        private void fail(Throwable ex) {
            finish(() -> result.completeExceptionally(ex));
        }

        private void finish(Runnable complete) {
            finished = true;
            if (failed == null) {
                synchronized (state) {
                    state.readLookup = null;
                }
            }
            client.executeInBizExecutor(complete);
        }
    }

    public void refreshReadServer(GroupInfo group, RaftNode node) {
        GroupInfo current = group.state.info;
        if (current != null && node != null && current.readServer == node) {
            current.readCache.readRefreshMillis = System.currentTimeMillis();
        }
    }

    public void markReadServerFailed(GroupInfo group, RaftNode node) {
        lock.lock();
        try {
            if (group.state.info != null && group.contains(node)) {
                group.state.markReadServerFailed(node);
            }
        } finally {
            lock.unlock();
        }
    }

    void updateFirstLeaderFailTime(GroupInfo group) {
        lock.lock();
        try {
            GroupInfo current = group.state.info;
            if (current == null || current.route != group.route || group.leader == null) {
                return;
            }
            group.state.server(group.leader).lastFailureMillis = System.currentTimeMillis();
            if (group.route.firstFailTime == null) {
                group.route.firstFailTime = new DtTime();
            }
        } finally {
            lock.unlock();
        }
    }

    GroupInfo updateLeaderFromExtra(byte[] extra, GroupInfo lastReqGroupInfo) {
        GroupState state = lastReqGroupInfo.state;
        int suggestedId = 0;
        if (extra != null) {
            try {
                suggestedId = Integer.parseInt(new String(extra, StandardCharsets.UTF_8));
            } catch (NumberFormatException e) {
                log.error("receive NOT_RAFT_LEADER with invalid new leader, groupId={}", state.groupId);
            }
        }
        lock.lock();
        try {
            GroupInfo current = state.info;
            if (current == null) {
                return null;
            }
            if (current.route != lastReqGroupInfo.route) {
                return current.leader != null && current.leader != lastReqGroupInfo.leader
                        && current.leader.nodeId == suggestedId ? current : null;
            }
            RaftNode leader = suggestedId > 0 ? parseLeader(current, suggestedId) : null;
            if (leader != null && leader != lastReqGroupInfo.leader) {
                return acceptLeader(state, leader);
            }
            if (current.leader != null) {
                log.warn("receive NOT_RAFT_LEADER without a usable redirect, groupId={}, nodeId={}",
                        state.groupId, current.leader.nodeId);
                state.setLeader(null, null);
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public CompletableFuture<GroupInfo> fetchLeader(int groupId) {
        client.checkStatus();
        GroupInfo group = getGroup(groupId);
        return group == null ? DtUtil.failedFuture(new NoSuchGroupException(groupId))
                : RaftClient.copyLookup(updateLeaderInfo(group, true));
    }

    CompletableFuture<GroupInfo> updateLeaderInfo(GroupInfo group, boolean force) {
        GroupState state = group.state;
        lock.lock();
        try {
            GroupInfo current = state.info;
            if (current == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(state.groupId));
            }
            if (!force && current.route.isHealthy()) {
                return CompletableFuture.completedFuture(current);
            }
            if (state.leaderLookup != null) {
                return state.leaderLookup.result;
            }
            if (!force && state.lastFindLeaderFailTime != null
                    && System.nanoTime() - state.lastFindLeaderFailTime.createTimeNanos < 1_000_000_000) {
                return DtUtil.failedFuture(new RaftException("find leader fail recently"));
            }
            if (current.leader != null) {
                // Ignore feedback from requests sent before this refresh, even for the same leader.
                state.setLeader(current.leader, current.route.firstFailTime);
            }
            return startLeaderLookup(state);
        } finally {
            lock.unlock();
        }
    }

    private CompletableFuture<GroupInfo> startLeaderLookup(GroupState state) {
        log.info("find leader for group {}", state.groupId);
        LeaderLookup lookup = new LeaderLookup(state);
        state.lastFindLeaderFailTime = null;
        state.leaderLookup = lookup;
        lookup.probeNext(); // may complete inline
        return lookup.result;
    }

    private GroupInfo acceptLeader(GroupState state, RaftNode leader) {
        state.setLeader(leader, null);
        return completeLeaderLookup(state, null);
    }

    private GroupInfo completeLeaderLookup(GroupState state, Throwable ex) {
        GroupInfo updated = state.info;
        LeaderLookup lookup = state.leaderLookup;
        if (lookup != null) {
            state.leaderLookup = null;
            // An inline probe or connect may hold the raft lock reentrantly.
            client.executeInBizExecutor(() -> {
                if (ex == null) {
                    lookup.result.complete(updated);
                } else {
                    lookup.result.completeExceptionally(ex);
                }
            });
        }
        return updated;
    }

    final class LeaderLookup {
        private final GroupState state;
        private final int groupId;
        private final CompletableFuture<GroupInfo> result;
        private final Iterator<Server> candidates;

        LeaderLookup(GroupState state) {
            this.state = state;
            groupId = state.groupId;
            // A membership change replaces the probe, not the waiters.
            result = state.leaderLookup == null ? new CompletableFuture<>() : state.leaderLookup.result;
            candidates = orderedCandidates(state.info, false).iterator();
        }

        // caller holds the RaftClient lock
        void probeNext() {
            if (!candidates.hasNext()) {
                log.warn("can't find leader for group {}", groupId);
                state.setLeader(null, null);
                state.lastFindLeaderFailTime = new DtTime();
                completeLeaderLookup(state, new RaftException("can't find leader for group " + groupId));
                return;
            }
            Server server = candidates.next();
            try {
                client.queryRaftServerStatus(server.node, groupId, client.createProbeTimeout())
                        .whenComplete((resp, ex) -> runInLock(() -> handleResponse(server, resp, ex)));
            } catch (Exception e) {
                runInLock(() -> handleResponse(server, null, e));
            }
        }

        private void runInLock(Runnable step) {
            lock.lock();
            try {
                if (state.leaderLookup == this) {
                    step.run();
                }
            } catch (Throwable e) {
                BugLog.log("find leader for group " + groupId + " failed", e);
                if (state.leaderLookup == this) {
                    completeLeaderLookup(state, e);
                }
            } finally {
                lock.unlock();
            }
        }

        private void handleResponse(Server server, QueryStatusResp status, Throwable ex) {
            RaftNode node = server.node;
            if (ex != null) {
                Throwable cause = DtUtil.rootCause(ex);
                if (!(cause instanceof NetTimeoutBeforeSendException)) {
                    if (cancelOnClientError(cause)) {
                        return;
                    }
                    server.lastFailureMillis = System.currentTimeMillis();
                }
                log.warn("query leader from {} fail: {}", node, ex.toString());
            } else if (status == null) {
                log.error("query leader from {} fail, result is null", node);
            } else if (status.isStopped()) {
                server.lastFailureMillis = System.currentTimeMillis();
                log.info("group is stopped on node {}, try next", node.nodeId);
            } else if (status.leaderId < 0) {
                log.error("query leader from {} fail, leader id illegal: {}", node, status.leaderId);
            } else if (status.leaderId == 0) {
                log.info("node {} has no leader now", node.nodeId);
            } else {
                RaftNode leader = parseLeader(state.info, status.leaderId);
                if (leader != null) {
                    connectToLeader(leader);
                    return;
                }
            }
            probeNext();
        }

        private void connectToLeader(RaftNode leader) {
            if (leader.peer.status == PeerStatus.connected) {
                handleConnect(leader, null);
                return;
            }
            log.debug("find leader for group {}: {}", groupId, leader);
            try {
                nioClient.connect(leader.peer).whenComplete((v, ex) -> runInLock(() -> handleConnect(leader, ex)));
            } catch (Exception e) {
                handleConnect(leader, e);
            }
        }

        private void handleConnect(RaftNode leader, Throwable ex) {
            if (ex == null) {
                log.info("group {} connected to leader: {}", groupId, leader);
                acceptLeader(state, leader);
            } else if (!cancelOnClientError(DtUtil.rootCause(ex))) {
                state.server(leader).lastFailureMillis = System.currentTimeMillis();
                log.warn("connect to leader {} fail", leader, ex);
                state.setLeader(null, null);
                completeLeaderLookup(state, new RaftException("connect to leader " + leader + " fail", ex));
            }
        }

        private boolean cancelOnClientError(Throwable cause) {
            if (!RaftClient.isClientRpcError(cause)) {
                return false;
            }
            completeLeaderLookup(state, cause);
            return true;
        }
    }

    private static RaftNode parseLeader(GroupInfo groupInfo, int leaderId) {
        RaftNode leader = groupInfo.findNode(leaderId);
        if (leader == null) {
            log.warn("leader {} not in group {}", leaderId, groupInfo.groupId);
        }
        return leader;
    }
}
