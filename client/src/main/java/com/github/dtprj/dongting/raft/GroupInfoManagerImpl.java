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
import com.github.dtprj.dongting.common.IntObjMap;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.raft.GroupInfo.Server;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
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

    private final RaftClient client;
    private final NioClient nioClient;
    private final ReentrantLock lock;
    // Watch callers can register lookups under the watch lock, without taking the raft lock.
    private final IntObjMap<ReadServerLookup> pendingReadLookups = new IntObjMap<>();
    // key is groupId
    private final ConcurrentHashMap<Integer, GroupInfo> groups = new ConcurrentHashMap<>();

    GroupInfoManagerImpl(RaftClient client, NioClient nioClient, ReentrantLock lock) {
        this.client = client;
        this.nioClient = nioClient;
        this.lock = lock;
    }

    @Override
    public GroupInfo getGroup(Integer groupId) {
        return groups.get(groupId);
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

    private void addOrUpdateGroupInLock(int groupId, int[] serverIds) throws NetException {
        for (int id : serverIds) {
            if (client.allNodes.get(id) == null) {
                throw new RaftException("node " + id + " not exist");
            }
        }
        GroupInfo oldGroupInfo = groups.get(groupId);
        if (!isMemberChanged(serverIds, oldGroupInfo)) {
            return;
        }
        List<RaftNode> managedServers = new ArrayList<>(serverIds.length);
        RaftNode leader = null;
        for (int nodeId : serverIds) {
            RaftNode n = client.allNodes.get(nodeId);
            managedServers.add(n);
            if (oldGroupInfo != null) {
                RaftNode oldLeader = oldGroupInfo.leader;
                if (oldLeader != null && oldLeader == n) {
                    // old leader in the new servers list
                    leader = oldLeader;
                }
            }
        }

        for (RaftNode n : managedServers) {
            if (n.peer.status == PeerStatus.not_connect) {
                nioClient.connect(n.peer);
            }
        }

        boolean oldLeaderOK = leader != null && leader.peer.status == PeerStatus.connected
                && oldGroupInfo.firstLeaderFailTime == null;
        // non-null means pending: a future is completed only after its GroupInfo leaves the map
        boolean findInProgress = oldGroupInfo != null && oldGroupInfo.leaderFuture != null;
        boolean needFindLeader = !oldLeaderOK || findInProgress;
        GroupInfo gi = oldGroupInfo == null
                ? GroupInfo.newGroup(groupId, managedServers)
                : oldGroupInfo.replaceServers(managedServers, leader, needFindLeader);
        if (needFindLeader) {
            log.info("find leader for group {}", groupId);
        } else {
            log.info("use old leader for group {}, leader={}", groupId, leader.nodeId);
        }
        // Publish before probing: a status query may complete inline.
        ReadServerLookup readLookup;
        synchronized (pendingReadLookups) {
            groups.put(groupId, gi);
            readLookup = pendingReadLookups.get(groupId);
        }
        if (readLookup != null) {
            readLookup.start(gi);
        }
        if (oldGroupInfo != null) {
            client.fireGroupChanged(groupId);
        }
        if (gi.leaderFuture != null) {
            new LeaderLookup(gi).probeNext();
        }
    }

    @Override
    public void removeGroup(int groupId) {
        client.checkStatus();
        lock.lock();
        try {
            GroupInfo oldGroupInfo;
            ReadServerLookup readLookup;
            synchronized (pendingReadLookups) {
                oldGroupInfo = groups.remove(groupId);
                readLookup = pendingReadLookups.get(groupId);
            }
            if (oldGroupInfo != null) {
                if (readLookup != null) {
                    readLookup.fail(new NoSuchGroupException(groupId));
                }
                client.fireGroupChanged(groupId);
                if (oldGroupInfo.leaderFuture != null) {
                    completeLeaderFuture(oldGroupInfo.leaderFuture, null, new NoSuchGroupException(groupId));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    boolean isNodeInUseInLock(int nodeId) {
        for (GroupInfo gi : groups.values()) {
            for (Server server : gi.servers) {
                if (server.node.nodeId == nodeId) {
                    return true;
                }
            }
        }
        return false;
    }

    public RaftNode getCachedReadServer(GroupInfo group) {
        RaftNode node = group.readServer;
        if (node == null || node.peer.status != PeerStatus.connected) {
            return null;
        }
        long age = System.currentTimeMillis() - group.readServerRefreshMillis;
        return age >= 0 && age < GroupInfo.READ_SERVER_TTL_MILLIS ? node : null;
    }

    @Override
    public CompletableFuture<GroupInfo> fetchReadServer(int groupId) {
        client.checkStatus();
        return RaftClient.copyLookup(sharedReadLookup(groupId));
    }

    public CompletableFuture<GroupInfo> fetchReadServer(GroupInfo group, DtTime deadline) {
        CompletableFuture<GroupInfo> lookup = sharedReadLookup(group.groupId);
        return deadline == null ? RaftClient.copyLookup(lookup) : client.awaitLookup(lookup, deadline,
                () -> new NetTimeoutException("timeout selecting read replica for group " + group.groupId));
    }

    /** Finds a readable node other than the failed one. */
    public CompletableFuture<GroupInfo> findReadServerAfterFailure(GroupInfo group, RaftNode failed) {
        ReadServerLookup lookup = new ReadServerLookup(group.groupId, Objects.requireNonNull(failed));
        lookup.start(group);
        return lookup.result;
    }

    private CompletableFuture<GroupInfo> sharedReadLookup(int groupId) {
        GroupInfo group;
        ReadServerLookup lookup;
        synchronized (pendingReadLookups) {
            group = groups.get(groupId);
            if (group == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(groupId));
            }
            lookup = pendingReadLookups.get(groupId);
            if (lookup != null) {
                return lookup.result;
            }
            lookup = new ReadServerLookup(groupId, null);
            pendingReadLookups.put(groupId, lookup);
        }
        lookup.start(group);
        return lookup.result;
    }

    private static long recentFailure(Server server, long now) {
        long age = now - server.lastFailureMillis;
        return age >= 0 && age < 60_000 ? server.lastFailureMillis : 0;
    }

    private List<Server> orderedCandidates(GroupInfo gi, boolean forRead) {
        List<Server> candidates = new ArrayList<>(gi.servers);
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

    private final class ReadServerLookup {
        final int groupId;
        final RaftNode failed;
        final CompletableFuture<GroupInfo> result = new CompletableFuture<>();
        boolean finished; // guarded by the raft lock

        ReadServerLookup(int groupId, RaftNode failed) {
            this.groupId = groupId;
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
                GroupInfo current = groups.get(groupId);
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
                markReadServerFailedInLock(current, current.server(failed));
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
            if (ex == null && resp != null && resp.isReadyForLocalRead() && (sameMembers || current.contains(node))) {
                GroupInfo selected = cacheReadServer(current, node);
                finish(() -> result.complete(selected));
                return;
            }
            Throwable cause = ex == null ? null : DtUtil.rootCause(ex);
            boolean expired = cause instanceof NetTimeoutBeforeSendException;
            boolean clientError = !expired && RaftClient.isClientRpcError(cause);
            if (!expired && !clientError) {
                markReadServerFailedInLock(current, current.server(node));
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
                synchronized (pendingReadLookups) {
                    pendingReadLookups.remove(groupId);
                }
            }
            client.executeInBizExecutor(complete);
        }
    }

    private GroupInfo cacheReadServer(GroupInfo current, RaftNode node) {
        if (current.readServer == node) {
            current.readServerRefreshMillis = System.currentTimeMillis();
            return current;
        }
        GroupInfo selected = current.withReadServer(node);
        groups.put(current.groupId, selected);
        return selected;
    }

    public void refreshReadServer(int groupId, RaftNode node) {
        GroupInfo current = getGroup(groupId);
        if (current != null && node != null && current.readServer == node) {
            current.readServerRefreshMillis = System.currentTimeMillis();
        }
    }

    public void markReadServerFailed(GroupInfo gi, RaftNode node) {
        lock.lock();
        try {
            GroupInfo current = groups.get(gi.groupId);
            if (current != null && gi.contains(node)) {
                markReadServerFailedInLock(current, current.server(node));
            }
        } finally {
            lock.unlock();
        }
    }

    private void markReadServerFailedInLock(GroupInfo current, Server server) {
        if (server != null) {
            server.lastFailureMillis = System.currentTimeMillis();
            if (current.readServer == server.node) {
                groups.put(current.groupId, current.withReadServer(null));
            }
        }
    }

    private GroupInfo finishLeaderLookup(GroupInfo gi, GroupInfo updated, Throwable ex) {
        groups.put(gi.groupId, updated);
        if (gi.leaderFuture != null) {
            completeLeaderFuture(gi.leaderFuture, updated, ex);
        }
        return updated;
    }

    private void completeLeaderFuture(CompletableFuture<GroupInfo> future, GroupInfo updated, Throwable ex) {
        // The caller may hold the raft lock reentrantly after an inline probe or connect.
        client.executeInBizExecutor(() -> {
            if (ex == null) {
                future.complete(updated);
            } else {
                future.completeExceptionally(ex);
            }
        });
    }

    private static boolean isMemberChanged(int[] serverIds, GroupInfo oldGroupInfo) {
        if (oldGroupInfo == null || oldGroupInfo.servers.size() != serverIds.length) {
            return true;
        }
        HashSet<Integer> oldServerIds = new HashSet<>();
        for (Server server : oldGroupInfo.servers) {
            oldServerIds.add(server.node.nodeId);
        }
        HashSet<Integer> newServerIds = new HashSet<>();
        for (int id : serverIds) {
            newServerIds.add(id);
        }
        return !oldServerIds.equals(newServerIds);
    }

    void updateFirstLeaderFailTime(GroupInfo oldGroupInfo) {
        lock.lock();
        try {
            GroupInfo current = groups.get(oldGroupInfo.groupId);
            if (current == null || current.generation != oldGroupInfo.generation) {
                return;
            }
            if (current.leader != null) {
                current.server(current.leader).lastFailureMillis = System.currentTimeMillis();
            }
            if (current.firstLeaderFailTime == null) {
                groups.put(current.groupId, current.withFirstLeaderFailTime());
            }
        } finally {
            lock.unlock();
        }
    }

    GroupInfo updateLeaderFromExtra(byte[] extra, GroupInfo lastReqGroupInfo) {
        if (extra == null) {
            log.warn("receive NOT_RAFT_LEADER, but no new leader info, groupId={}", lastReqGroupInfo.groupId);
            return null;
        }
        int suggestLeaderId;
        try {
            suggestLeaderId = Integer.parseInt(new String(extra, StandardCharsets.UTF_8));
        } catch (NumberFormatException e) {
            log.error("receive NOT_RAFT_LEADER with invalid new leader, groupId={}", lastReqGroupInfo.groupId);
            return null;
        }
        lock.lock();
        try {
            GroupInfo currentGroupInfo = groups.get(lastReqGroupInfo.groupId);
            if (currentGroupInfo == null) {
                log.error("group {} is removed", lastReqGroupInfo.groupId);
                return null;
            }
            if (currentGroupInfo.generation != lastReqGroupInfo.generation) {
                if (currentGroupInfo.leader != null && currentGroupInfo.leader.nodeId == suggestLeaderId) {
                    return currentGroupInfo;
                } else {
                    // group info changed, drop the result
                    log.warn("groupInfo changed, groupId={}", lastReqGroupInfo.groupId);
                    return null;
                }
            }
            RaftNode leader = parseLeader(currentGroupInfo, suggestLeaderId);
            if (leader != null) {
                return finishLeaderLookup(currentGroupInfo, currentGroupInfo.withLeader(leader), null);
            } else {
                return null;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public CompletableFuture<GroupInfo> fetchLeader(int groupId) {
        client.checkStatus();
        // Keep cancellation or completion by the caller off the shared leader future.
        return RaftClient.copyLookup(updateLeaderInfo(groupId, true));
    }

    CompletableFuture<GroupInfo> updateLeaderInfo(Integer groupId, boolean force) {
        lock.lock();
        try {
            GroupInfo gi = groups.get(groupId);
            if (gi == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(groupId));
            }
            if (!force) {
                if (gi.leader != null && gi.leader.peer.status == PeerStatus.connected && gi.firstLeaderFailTime == null) {
                    return CompletableFuture.completedFuture(gi);
                }
                if (gi.leaderFuture != null) {
                    return gi.leaderFuture;
                }
                if (gi.lastFindLeaderFailTime != null
                        && System.nanoTime() - gi.lastFindLeaderFailTime.createTimeNanos < 1_000_000_000) {
                    return DtUtil.failedFuture(new RaftException("find leader fail recently"));
                }
            }
            GroupInfo newGroupInfo = gi.startFindLeader();
            groups.put(groupId, newGroupInfo);
            log.info("try find leader for group {}", groupId);
            new LeaderLookup(newGroupInfo).probeNext();
            return newGroupInfo.leaderFuture;
        } finally {
            lock.unlock();
        }
    }

    private final class LeaderLookup {
        private final int groupId;
        private final int generation;
        private final Iterator<Server> candidates;

        LeaderLookup(GroupInfo group) {
            groupId = group.groupId;
            generation = group.generation;
            candidates = orderedCandidates(group, false).iterator();
        }

        private GroupInfo currentGroup() {
            GroupInfo current = groups.get(groupId);
            return current != null && current.generation == generation ? current : null;
        }

        // caller holds the RaftClient lock
        void probeNext() {
            if (!candidates.hasNext()) {
                GroupInfo current = currentGroup();
                if (current != null) {
                    log.warn("can't find leader for group {}", groupId);
                    finishLeaderLookup(current, current.withFindLeaderFailTime(),
                            new RaftException("can't find leader for group " + groupId));
                }
                return;
            }
            Server server = candidates.next();
            try {
                client.queryRaftServerStatus(server.node, groupId, client.createProbeTimeout())
                        .whenComplete((resp, ex) -> onResponse(server, resp, ex));
            } catch (Exception e) {
                onResponse(server, null, e);
            }
        }

        private void onResponse(Server server, QueryStatusResp status, Throwable ex) {
            lock.lock();
            try {
                handleResponse(server, status, ex);
            } catch (Throwable e) {
                onUnexpectedError(e);
            } finally {
                lock.unlock();
            }
        }

        private void handleResponse(Server server, QueryStatusResp status, Throwable ex) {
            RaftNode node = server.node;
            GroupInfo current = currentGroup();
            if (current == null) {
                return;
            }
            if (ex != null) {
                Throwable cause = DtUtil.rootCause(ex);
                if (!(cause instanceof NetTimeoutBeforeSendException)) {
                    if (cancelOnClientError(current, cause)) {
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
                RaftNode leader = parseLeader(current, status.leaderId);
                if (leader != null) {
                    connectToLeader(current, leader);
                    return;
                }
            }
            probeNext();
        }

        private void connectToLeader(GroupInfo current, RaftNode leader) {
            if (leader.peer.status == PeerStatus.connected) {
                log.info("group {} connected to leader: {}", groupId, leader);
                finishLeaderLookup(current, current.withLeader(leader), null);
                return;
            }
            log.debug("find leader for group {}: {}", groupId, leader);
            try {
                nioClient.connect(leader.peer).whenComplete((v, ex) -> onConnect(leader, ex));
            } catch (Exception e) {
                onConnect(leader, e);
            }
        }

        private void onConnect(RaftNode leader, Throwable ex) {
            lock.lock();
            try {
                handleConnect(leader, ex);
            } catch (Throwable e) {
                onUnexpectedError(e);
            } finally {
                lock.unlock();
            }
        }

        private void handleConnect(RaftNode leader, Throwable ex) {
            GroupInfo current = currentGroup();
            if (current == null) {
                return;
            }
            if (ex == null) {
                log.info("group {} connected to leader: {}", groupId, leader);
                finishLeaderLookup(current, current.withLeader(leader), null);
            } else if (!cancelOnClientError(current, DtUtil.rootCause(ex))) {
                current.server(leader).lastFailureMillis = System.currentTimeMillis();
                log.warn("connect to leader {} fail", leader, ex);
                finishLeaderLookup(current, current.withoutLeader(),
                        new RaftException("connect to leader " + leader + " fail", ex));
            }
        }

        private void onUnexpectedError(Throwable e) {
            BugLog.log("find leader for group " + groupId + " failed", e);
            GroupInfo current = currentGroup();
            if (current != null) {
                finishLeaderLookup(current, current.cancelFindLeader(), e);
            }
        }

        private boolean cancelOnClientError(GroupInfo current, Throwable cause) {
            if (!RaftClient.isClientRpcError(cause)) {
                return false;
            }
            finishLeaderLookup(current, current.cancelFindLeader(), cause);
            return true;
        }
    }

    private static RaftNode parseLeader(GroupInfo groupInfo, int leaderId) {
        for (Server server : groupInfo.servers) {
            RaftNode ni = server.node;
            if (ni.nodeId == leaderId) {
                return ni;
            }
        }
        log.warn("leader {} not in group {}", leaderId, groupInfo.groupId);
        return null;
    }
}
