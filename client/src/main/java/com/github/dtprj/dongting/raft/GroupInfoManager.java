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

import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import static java.util.Collections.unmodifiableList;

/**
 * Manages the client's groups and finds leaders and read servers.
 *
 * @author huangli
 */
final class GroupInfoManager {
    private static final DtLog log = DtLogs.getLogger(GroupInfoManager.class);

    private final RaftClient client;
    private final NioClient nioClient;
    private final ReentrantLock lock;
    // key is groupId
    private final ConcurrentHashMap<Integer, GroupInfo> groups = new ConcurrentHashMap<>();

    GroupInfoManager(RaftClient client, NioClient nioClient, ReentrantLock lock) {
        this.client = client;
        this.nioClient = nioClient;
        this.lock = lock;
    }

    GroupInfo getGroup(Integer groupId) {
        return groups.get(groupId);
    }

    void addOrUpdateGroup(int groupId, int[] serverIds) throws NetException {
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
        List<RaftNode> managedServers = new ArrayList<>();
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

        Collections.shuffle(managedServers);
        boolean oldLeaderOK = leader != null && leader.peer.status == PeerStatus.connected
                && oldGroupInfo.leaderFailTime == null;
        // non-null means pending: a future is completed only after its GroupInfo leaves the map
        boolean findInProgress = oldGroupInfo != null && oldGroupInfo.leaderFuture != null;
        boolean needFindLeader = !oldLeaderOK || findInProgress;
        List<RaftNode> newServers = unmodifiableList(managedServers);
        GroupInfo gi = oldGroupInfo == null
                ? GroupInfo.newGroup(groupId, newServers)
                : oldGroupInfo.replaceServers(newServers, leader, needFindLeader);
        if (needFindLeader) {
            log.info("find leader for group {}", groupId);
        } else {
            log.info("use old leader for group {}, leader={}", groupId, leader.nodeId);
        }
        // Publish the new group before leader lookup. The queryRaftServerStatus() in findLeader()
        // may complete immediately and re-enter processLeaderQueryResult() in the current thread via CompletableFuture.
        groups.put(groupId, gi);
        if (oldGroupInfo != null) {
            client.fireGroupChanged(groupId);
        }
        if (gi.leaderFuture != null) {
            findLeader(gi, gi.servers.iterator());
            finishOldGroupFutureIfNecessary(gi, oldGroupInfo);
        }
    }

    void removeGroup(int groupId) {
        lock.lock();
        try {
            GroupInfo oldGroupInfo = groups.remove(groupId);
            if (oldGroupInfo != null) {
                client.fireGroupChanged(groupId);
                if (oldGroupInfo.leaderFuture != null) {
                    oldGroupInfo.leaderFuture.completeExceptionally(new RaftException("group removed " + groupId));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    boolean isNodeInUseInLock(int nodeId) {
        for (GroupInfo gi : groups.values()) {
            for (RaftNode n : gi.servers) {
                if (n.nodeId == nodeId) {
                    return true;
                }
            }
        }
        return false;
    }

    CompletableFuture<RaftNode> findReadServer(GroupInfo gi, RaftNode failedServer,
                                              Function<RaftNode, CompletableFuture<QueryStatusResp>> query) {
        CompletableFuture<RaftNode> result = new CompletableFuture<>();
        // The caller may hold the watch lock; only take the raft lock after dispatch.
        client.executeInBizExecutor(() -> {
            try {
                if (failedServer != null) {
                    markReadServerFailed(gi.groupId, failedServer);
                }
                GroupInfo current = groups.get(gi.groupId);
                if (current == null || current.servers != gi.servers) {
                    result.complete(null);
                    return;
                }
                List<RaftNode> candidates = new ArrayList<>(gi.servers);
                long age = System.currentTimeMillis() - current.lastReadServerFailMillis;
                RaftNode failed = age >= 0 && age < GroupInfo.READ_SERVER_TTL_MILLIS ? current.lastFailedReadServer : null;
                // health (connected, fewer connect retries) outranks the non-leader preference
                candidates.sort(Comparator.comparingInt((RaftNode n) -> n == failed ? 1 : 0)
                        .thenComparingInt(n -> n.peer.status == PeerStatus.connected ? 0 : 1)
                        .thenComparingInt(n -> n.peer.connectRetryCount)
                        .thenComparingInt(n -> n == current.leader ? 1 : 0)
                        .thenComparingInt(n -> n == current.readServer ? 0 : 1));
                probeReadServer(gi, candidates.iterator(), query, result);
            } catch (Throwable e) {
                log.error("find read server failed, groupId={}", gi.groupId, e);
                result.completeExceptionally(e);
            }
        });
        return result;
    }

    private void probeReadServer(GroupInfo gi, Iterator<RaftNode> candidates,
                                 Function<RaftNode, CompletableFuture<QueryStatusResp>> query,
                                 CompletableFuture<RaftNode> result) {
        if (result.isDone()) {
            return;
        }
        GroupInfo current = groups.get(gi.groupId);
        if (current == null || current.servers != gi.servers) {
            result.complete(null);
            return;
        }
        RaftNode node = candidates.next();
        CompletableFuture<QueryStatusResp> f;
        try {
            // connect completes in io thread, keep the query off it
            f = node.peer.status == PeerStatus.connected ? query.apply(node)
                    : nioClient.connect(node.peer)
                            .thenComposeAsync(v -> query.apply(node), client::executeInBizExecutor);
        } catch (Exception e) {
            f = DtUtil.failedFuture(e);
        }
        f.whenCompleteAsync((resp, ex) -> {
            try {
                if (result.isDone()) {
                    return;
                }
                if (ex == null && resp != null && resp.isReadyForLocalRead()) {
                    result.complete(updateReadServer(gi, node, true) ? node : null);
                } else if (ex != null && RaftClient.isClientRpcError(DtUtil.rootCause(ex))) {
                    result.completeExceptionally(DtUtil.rootCause(ex));
                } else {
                    updateReadServer(gi, node, false);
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
                    if (candidates.hasNext()) {
                        probeReadServer(gi, candidates, query, result);
                    } else {
                        result.complete(null);
                    }
                }
            } catch (Throwable e) {
                log.error("find read server failed, groupId={}", gi.groupId, e);
                result.completeExceptionally(e);
            }
        }, client::executeInBizExecutor);
    }

    private boolean updateReadServer(GroupInfo gi, RaftNode node, boolean ready) {
        lock.lock();
        try {
            GroupInfo current = groups.get(gi.groupId);
            if (current == null || current.servers != gi.servers) {
                return false;
            }
            if (ready) {
                if (current.readServer == node) {
                    current.readServerRefreshMillis = System.currentTimeMillis();
                } else {
                    groups.put(current.groupId, current.withReadServer(node));
                }
            } else {
                groups.put(current.groupId, current.withReadServerFailure(node));
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    void markReadServerFailed(int groupId, RaftNode node) {
        lock.lock();
        try {
            GroupInfo current = groups.get(groupId);
            if (current != null && current.servers.contains(node)) {
                groups.put(groupId, current.withReadServerFailure(node));
            }
        } finally {
            lock.unlock();
        }
    }

    private GroupInfo replaceGroupInfo(GroupInfo old, GroupInfo newGroupInfo) {
        groups.put(newGroupInfo.groupId, newGroupInfo);
        finishOldGroupFutureIfNecessary(newGroupInfo, old);
        return newGroupInfo;
    }

    // The caller must ensure that groups.put() has been invoked before calling this method,
    // so that re-entry via CompletableFuture callbacks can read the latest state from the map.
    private void finishOldGroupFutureIfNecessary(GroupInfo newGroupInfo, GroupInfo oldGroupInfo) {
        // use new leader future to complete the old one
        if (oldGroupInfo != null && oldGroupInfo.leaderFuture != null && !oldGroupInfo.leaderFuture.isDone()) {
            if (newGroupInfo.leaderFuture != null) {
                newGroupInfo.leaderFuture.whenComplete((result, ex) -> {
                    if (ex != null) {
                        oldGroupInfo.leaderFuture.completeExceptionally(ex);
                    } else {
                        oldGroupInfo.leaderFuture.complete(result);
                    }
                });
            } else if (newGroupInfo.leader != null) {
                oldGroupInfo.leaderFuture.complete(newGroupInfo);
            } else {
                oldGroupInfo.leaderFuture.completeExceptionally(new RaftException(
                        "can't found leader for group " + newGroupInfo.groupId));
            }
        }
    }

    private static boolean isMemberChanged(int[] serverIds, GroupInfo oldGroupInfo) {
        if (oldGroupInfo == null || oldGroupInfo.servers.size() != serverIds.length) {
            return true;
        }
        HashSet<Integer> oldServerIds = new HashSet<>();
        for (RaftNode n : oldGroupInfo.servers) {
            oldServerIds.add(n.nodeId);
        }
        HashSet<Integer> newServerIds = new HashSet<>();
        for (int id : serverIds) {
            newServerIds.add(id);
        }
        return !oldServerIds.equals(newServerIds);
    }

    void updateLeaderFailTime(GroupInfo oldGroupInfo) {
        if (oldGroupInfo.leaderFailTime != null) {
            return;
        }
        lock.lock();
        try {
            GroupInfo current = groups.get(oldGroupInfo.groupId);
            if (current == null || current.serversEpoch != oldGroupInfo.serversEpoch
                    || current.leaderFailTime != null) {
                return;
            }
            groups.put(current.groupId, current.withLeaderFailTime());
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
                return replaceGroupInfo(currentGroupInfo, currentGroupInfo.withLeader(leader));
            } else {
                return null;
            }
        } finally {
            lock.unlock();
        }
    }

    CompletableFuture<GroupInfo> updateLeaderInfo(Integer groupId, boolean force) {
        lock.lock();
        try {
            GroupInfo gi = groups.get(groupId);
            if (gi == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(groupId));
            }
            if (!force) {
                if (gi.leader != null && gi.leader.peer.status == PeerStatus.connected && gi.leaderFailTime == null) {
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
            GroupInfo newGroupInfo = replaceGroupInfo(gi, gi.startFindLeader());
            ArrayList<RaftNode> servers = new ArrayList<>(newGroupInfo.servers);
            Collections.shuffle(servers);
            Iterator<RaftNode> it = servers.iterator();
            log.info("try find leader for group {}", groupId);
            findLeader(newGroupInfo, it);
            return newGroupInfo.leaderFuture;
        } finally {
            lock.unlock();
        }
    }

    private void findLeader(GroupInfo gi, Iterator<RaftNode> it) {
        if (!it.hasNext()) {
            log.error("can't find leader for group {}", gi.groupId);
            // drop the future so a new find can start, and back off 1s
            groups.put(gi.groupId, gi.withFindLeaderFailTime());
            gi.leaderFuture.completeExceptionally(new RaftException("can't find leader for group " + gi.groupId));
            return;
        }
        RaftNode node = it.next();
        try {
            CompletableFuture<QueryStatusResp> s = client.queryRaftServerStatus(node.nodeId, gi.groupId);
            s.whenComplete((resp, ex) -> processLeaderQueryResult(gi, it, resp, ex, node));
        } catch (Exception e) {
            processLeaderQueryResult(gi, it, null, e, node);
        }
    }

    private void processLeaderQueryResult(GroupInfo findGi, Iterator<RaftNode> it, QueryStatusResp status,
                                          Throwable ex, RaftNode node) {
        lock.lock();
        try {
            GroupInfo gi = latestOfFind(findGi);
            if (gi == null) {
                return;
            }
            if (ex != null) {
                log.warn("query leader from {} fail: {}", node, ex.toString());
                findLeader(gi, it);
            } else {
                if (status == null) {
                    log.error("query leader from {} fail, result is null", node);
                    findLeader(gi, it);
                } else if (status.isStopped()) {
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
                            replaceGroupInfo(gi, gi.withLeader(leader));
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
                log.warn("connect to leader {} fail: {}", leader, e.toString());
                RaftException re = new RaftException("connect to leader " + leader + " fail", e);
                // Publish fallback group info before completing the future. The completion callback
                // may re-enter RaftClient immediately and should observe the updated map state.
                groups.put(gi.groupId, gi.withoutLeader());
                gi.leaderFuture.completeExceptionally(re);
            } else {
                log.info("group {} connected to leader: {}", gi.groupId, leader);
                replaceGroupInfo(gi, gi.withLeader(leader));
            }
        } finally {
            lock.unlock();
        }
    }

    private GroupInfo latestOfFind(GroupInfo findGi) {
        GroupInfo current = groups.get(findGi.groupId);
        if (current == null) {
            findGi.leaderFuture.completeExceptionally(new RaftException("group id removed: " + findGi.groupId));
            return null;
        }
        return current.serversEpoch == findGi.serversEpoch ? current : null;
    }

    private static RaftNode parseLeader(GroupInfo groupInfo, int leaderId) {
        for (RaftNode ni : groupInfo.servers) {
            if (ni.nodeId == leaderId) {
                return ni;
            }
        }
        log.warn("leader {} not in group {}", leaderId, groupInfo.groupId);
        return null;
    }
}
