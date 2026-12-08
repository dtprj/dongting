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
import java.util.function.BiConsumer;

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
    private final IntObjMap<CompletableFuture<GroupInfo>> pendingReadLookups = new IntObjMap<>();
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
        // Publish the new group before leader lookup. The queryRaftServerStatus() in findLeader()
        // may complete immediately and re-enter processLeaderQueryResult() in the current thread via CompletableFuture.
        CompletableFuture<GroupInfo> readFuture;
        synchronized (pendingReadLookups) {
            groups.put(groupId, gi);
            readFuture = pendingReadLookups.get(groupId);
        }
        if (readFuture != null) {
            startReadServerLookup(gi, null, readFuture);
        }
        if (oldGroupInfo != null) {
            client.fireGroupChanged(groupId);
        }
        if (gi.leaderFuture != null) {
            findLeader(gi, orderedCandidates(gi, false).iterator());
        }
    }

    @Override
    public void removeGroup(int groupId) {
        client.checkStatus();
        lock.lock();
        try {
            GroupInfo oldGroupInfo;
            CompletableFuture<GroupInfo> readFuture;
            synchronized (pendingReadLookups) {
                oldGroupInfo = groups.remove(groupId);
                readFuture = pendingReadLookups.remove(groupId);
            }
            if (oldGroupInfo != null) {
                if (readFuture != null) {
                    client.executeInBizExecutor(() -> readFuture.completeExceptionally(new NoSuchGroupException(groupId)));
                }
                client.fireGroupChanged(groupId);
                if (oldGroupInfo.leaderFuture != null) {
                    oldGroupInfo.leaderFuture.completeExceptionally(new NoSuchGroupException(groupId));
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
        CompletableFuture<GroupInfo> result = new CompletableFuture<>();
        startReadServerLookup(group, Objects.requireNonNull(failed), result);
        return result;
    }

    private CompletableFuture<GroupInfo> sharedReadLookup(int groupId) {
        GroupInfo group;
        CompletableFuture<GroupInfo> result;
        synchronized (pendingReadLookups) {
            group = groups.get(groupId);
            if (group == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(groupId));
            }
            result = pendingReadLookups.get(groupId);
            if (result != null) {
                return result;
            }
            result = new CompletableFuture<>();
            pendingReadLookups.put(groupId, result);
        }
        startReadServerLookup(group, null, result);
        return result;
    }

    private void startReadServerLookup(GroupInfo group, RaftNode failed, CompletableFuture<GroupInfo> result) {
        BiConsumer<GroupInfo, Throwable> finish = (selected, ex) ->
                finishReadLookup(group, failed, result, selected, ex);
        try {
            client.executeInBizExecutor(() -> {
                try {
                    probeReadServer(group, readCandidates(group, failed).iterator(), finish);
                } catch (Throwable e) {
                    log.error("find read server failed, groupId={}", group.groupId, e);
                    finish.accept(null, e);
                }
            });
        } catch (Throwable e) {
            finish.accept(null, e);
        }
    }

    private List<Server> readCandidates(GroupInfo group, RaftNode failed) {
        lock.lock();
        try {
            GroupInfo current = groups.get(group.groupId);
            if (current == null || current.servers != group.servers) {
                return Collections.emptyList();
            }
            List<Server> candidates = orderedCandidates(current, true);
            if (failed != null) {
                markReadServerFailed(current, failed);
                long now = System.currentTimeMillis();
                candidates.removeIf(s -> s.node == failed || recentFailure(s, now) != 0);
            }
            return candidates;
        } finally {
            lock.unlock();
        }
    }

    private void finishReadLookup(GroupInfo group, RaftNode failed, CompletableFuture<GroupInfo> result,
                                  GroupInfo selected, Throwable ex) {
        if (failed == null) {
            synchronized (pendingReadLookups) {
                GroupInfo current = groups.get(group.groupId);
                if (current == null) {
                    return;
                }
                if (current.servers != group.servers) {
                    if (selected == null || current.readServer != selected.readServer) {
                        return; // Membership update or removal took over the shared future.
                    }
                    selected = current;
                }
                if (pendingReadLookups.get(group.groupId) != result) {
                    return;
                }
                pendingReadLookups.remove(group.groupId);
            }
        } else {
            GroupInfo current = groups.get(group.groupId);
            if (current == null) {
                result.completeExceptionally(new NoSuchGroupException(group.groupId));
                return;
            }
            if (current.servers != group.servers) {
                if (selected == null || current.readServer != selected.readServer) {
                    startReadServerLookup(current, failed, result);
                    return;
                }
                selected = current;
            }
        }
        if (ex == null) {
            result.complete(selected);
        } else {
            result.completeExceptionally(ex);
        }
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

    private void probeReadServer(GroupInfo gi, Iterator<Server> candidates,
                                 BiConsumer<GroupInfo, Throwable> finish) {
        GroupInfo current = groups.get(gi.groupId);
        if (current == null || current.servers != gi.servers) {
            finish.accept(null, null);
            return;
        }
        if (!candidates.hasNext()) {
            finish.accept(null, new RaftException("no readable replica for group " + gi.groupId));
            return;
        }
        Server server = candidates.next();
        RaftNode node = server.node;
        CompletableFuture<QueryStatusResp> f;
        try {
            // NioClient waits for a connection within the status RPC deadline.
            f = client.queryRaftServerStatus(node, gi.groupId, client.createProbeTimeout());
        } catch (Exception e) {
            f = DtUtil.failedFuture(e);
        }
        f.whenCompleteAsync((resp, ex) -> {
            try {
                if (ex == null && resp != null && resp.isReadyForLocalRead()) {
                    GroupInfo selected = updateReadServer(gi, server, true);
                    finish.accept(selected, null);
                } else {
                    Throwable cause = ex == null ? null : DtUtil.rootCause(ex);
                    if (!(cause instanceof NetTimeoutBeforeSendException)) {
                        if (RaftClient.isClientRpcError(cause)) {
                            finish.accept(null, cause);
                            return;
                        }
                        updateReadServer(gi, server, false);
                    }
                    if (ex != null) {
                        log.warn("query read server {} for group {} failed: {}", node, gi.groupId, ex.toString());
                    } else if (resp != null) {
                        log.info("read server {} for group {} not ready: shouldStop={}, fatalError={}, finished={}, "
                                        + "installSnapshot={}, role={}, initFinished={}, initFailed={}, "
                                        + "lastApplyTimeToNowMillis={}, applyLagMillis={}",
                                node, gi.groupId, resp.isShouldStop(), resp.isFatalError(), resp.isFinished(),
                                resp.isInstallSnapshot(), resp.role, resp.isInitFinished(), resp.isInitFailed(),
                                resp.lastApplyTimeToNowMillis, resp.applyLagMillis);
                    } else {
                        log.info("read server {} for group {} status unavailable", node, gi.groupId);
                    }
                    probeReadServer(gi, candidates, finish);
                }
            } catch (Throwable e) {
                log.error("find read server failed, groupId={}", gi.groupId, e);
                finish.accept(null, e);
            }
        }, client::executeInBizExecutor);
    }

    private GroupInfo updateReadServer(GroupInfo gi, Server server, boolean ready) {
        lock.lock();
        try {
            GroupInfo current = groups.get(gi.groupId);
            if (current == null) {
                return null;
            }
            Server currentServer = current.server(server.node);
            if (currentServer == null) {
                return null;
            }
            if (ready) {
                RaftNode node = server.node;
                if (current.readServer == node) {
                    current.readServerRefreshMillis = System.currentTimeMillis();
                } else {
                    current = current.withReadServer(node);
                    groups.put(current.groupId, current);
                }
            } else {
                currentServer.lastFailureMillis = System.currentTimeMillis();
                if (current.readServer == server.node) {
                    current = current.withReadServer(null);
                    groups.put(current.groupId, current);
                }
            }
            return current;
        } finally {
            lock.unlock();
        }
    }

    public void refreshReadServer(int groupId, RaftNode node) {
        GroupInfo current = getGroup(groupId);
        if (current != null && node != null && current.readServer == node) {
            current.readServerRefreshMillis = System.currentTimeMillis();
        }
    }

    public void markReadServerFailed(GroupInfo gi, RaftNode node) {
        Server server = gi.server(node);
        if (server != null) {
            updateReadServer(gi, server, false);
        }
    }

    private GroupInfo finishLeaderLookup(GroupInfo gi, GroupInfo updated, Throwable ex) {
        // A completion callback can re-enter the client and must see the new snapshot.
        groups.put(gi.groupId, updated);
        if (gi.leaderFuture != null) {
            if (ex == null) {
                gi.leaderFuture.complete(updated);
            } else {
                gi.leaderFuture.completeExceptionally(ex);
            }
        }
        return updated;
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
            if (current == null || current.serversEpoch != oldGroupInfo.serversEpoch) {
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
            if (currentGroupInfo.serversEpoch != lastReqGroupInfo.serversEpoch) {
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
            findLeader(newGroupInfo, orderedCandidates(newGroupInfo, false).iterator());
            return newGroupInfo.leaderFuture;
        } finally {
            lock.unlock();
        }
    }

    private void findLeader(GroupInfo gi, Iterator<Server> it) {
        if (!it.hasNext()) {
            log.error("can't find leader for group {}", gi.groupId);
            // drop the future so a new find can start, and back off 1s
            finishLeaderLookup(gi, gi.withFindLeaderFailTime(),
                    new RaftException("can't find leader for group " + gi.groupId));
            return;
        }
        Server server = it.next();
        RaftNode node = server.node;
        try {
            CompletableFuture<QueryStatusResp> s = client.queryRaftServerStatus(node, gi.groupId, client.createProbeTimeout());
            s.whenComplete((resp, ex) -> processLeaderQueryResult(gi, it, resp, ex, server));
        } catch (Exception e) {
            processLeaderQueryResult(gi, it, null, e, server);
        }
    }

    private void processLeaderQueryResult(GroupInfo findGi, Iterator<Server> it, QueryStatusResp status,
                                          Throwable ex, Server server) {
        lock.lock();
        try {
            GroupInfo gi = latestOfFind(findGi);
            if (gi == null) {
                return;
            }
            RaftNode node = server.node;
            if (ex != null) {
                Throwable cause = DtUtil.rootCause(ex);
                if (!(cause instanceof NetTimeoutBeforeSendException)) {
                    if (cancelFindOnClientError(gi, cause)) {
                        return;
                    }
                    server.lastFailureMillis = System.currentTimeMillis();
                }
                log.warn("query leader from {} fail: {}", node, ex.toString());
                findLeader(gi, it);
            } else {
                if (status == null) {
                    log.error("query leader from {} fail, result is null", node);
                    findLeader(gi, it);
                } else if (status.isStopped()) {
                    server.lastFailureMillis = System.currentTimeMillis();
                    log.info("group is stopped on node {}, try next", node.nodeId);
                    findLeader(gi, it);
                } else if (status.leaderId < 0) {
                    log.error("query leader from {} fail, leader id illegal: {}", node, status.leaderId);
                    findLeader(gi, it);
                } else if (status.leaderId == 0) {
                    log.error("node {} has no leader now", node.nodeId);
                    findLeader(gi, it);
                } else {
                    RaftNode leader = parseLeader(gi, status.leaderId);
                    if (leader != null) {
                        log.debug("find leader for group {}: {}", gi.groupId, leader);
                        if (leader.peer.status == PeerStatus.connected) {
                            log.info("group {} connected to leader: {}", gi.groupId, leader);
                            finishLeaderLookup(gi, gi.withLeader(leader), null);
                        } else {
                            try {
                                nioClient.connect(leader.peer)
                                        .whenComplete((v, e) -> connectToLeaderCallback(gi, leader, e));
                            } catch (Exception e) {
                                log.error("connect to leader error", e);
                                connectToLeaderCallback(gi, leader, e);
                            }
                        }
                    } else {
                        findLeader(gi, it);
                    }
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void connectToLeaderCallback(GroupInfo findGi, RaftNode leader, Throwable e) {
        lock.lock();
        try {
            GroupInfo gi = latestOfFind(findGi);
            if (gi == null) {
                return;
            }
            if (e != null) {
                if (cancelFindOnClientError(gi, DtUtil.rootCause(e))) {
                    return;
                }
                gi.server(leader).lastFailureMillis = System.currentTimeMillis();
                log.warn("connect to leader {} fail: {}", leader, e.toString());
                RaftException re = new RaftException("connect to leader " + leader + " fail", e);
                finishLeaderLookup(gi, gi.withoutLeader(), re);
            } else {
                log.info("group {} connected to leader: {}", gi.groupId, leader);
                finishLeaderLookup(gi, gi.withLeader(leader), null);
            }
        } finally {
            lock.unlock();
        }
    }

    private boolean cancelFindOnClientError(GroupInfo gi, Throwable cause) {
        if (!RaftClient.isClientRpcError(cause)) {
            return false;
        }
        finishLeaderLookup(gi, gi.cancelFindLeader(), cause);
        return true;
    }

    private GroupInfo latestOfFind(GroupInfo findGi) {
        GroupInfo current = groups.get(findGi.groupId);
        return current != null && current.serversEpoch == findGi.serversEpoch ? current : null;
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
