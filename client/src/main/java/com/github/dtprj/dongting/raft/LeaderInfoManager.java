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
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;

/**
 * Holds the group/leader state of the client and is responsible for finding the leader of each group.
 *
 * @author huangli
 */
final class LeaderInfoManager {
    private static final DtLog log = DtLogs.getLogger(LeaderInfoManager.class);

    private final RaftClient client;
    private final NioClient nioClient;
    private final ReentrantLock lock;
    // key is groupId
    private final ConcurrentHashMap<Integer, GroupInfo> groups = new ConcurrentHashMap<>();

    LeaderInfoManager(RaftClient client, NioClient nioClient, ReentrantLock lock) {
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
        GroupInfo gi;
        int epoch = oldGroupInfo == null ? 0 : oldGroupInfo.serversEpoch + 1;
        boolean oldLeaderOK = leader != null && leader.peer.status == PeerStatus.connected
                && oldGroupInfo.lastLeaderFailTime == null;
        boolean findInProgress = oldGroupInfo != null && oldGroupInfo.leaderFuture != null
                && !oldGroupInfo.leaderFuture.isDone();
        if (oldLeaderOK && !findInProgress) {
            gi = new GroupInfo(groupId, unmodifiableList(managedServers), epoch, leader, false);
            log.info("use old leader for group {}, leader={}", groupId, leader.nodeId);
        } else {
            gi = new GroupInfo(groupId, unmodifiableList(managedServers), epoch, leader, true);
            log.info("find leader for group {}", groupId);
        }
        // Publish the new group before leader lookup. The queryRaftServerStatus() in findLeader()
        // may complete immediately and re-enter processLeaderQueryResult() in the current thread via CompletableFuture.
        groups.put(groupId, gi);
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

    private GroupInfo createAndPutGroupInfo(GroupInfo old, RaftNode leader, boolean createFuture) {
        GroupInfo gi = new GroupInfo(old.groupId, old.servers, old.serversEpoch + 1, leader, createFuture);
        groups.put(gi.groupId, gi);
        finishOldGroupFutureIfNecessary(gi, old);
        return gi;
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
        } else {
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
    }

    void updateLeaderFailTime(GroupInfo oldGroupInfo) {
        GroupInfo currentGroupInfo = groups.get(oldGroupInfo.groupId);
        if (currentGroupInfo != oldGroupInfo || currentGroupInfo.lastLeaderFailTime != null) {
            return;
        }
        lock.lock();
        try {
            currentGroupInfo = groups.get(oldGroupInfo.groupId);
            if (currentGroupInfo != oldGroupInfo || currentGroupInfo.lastLeaderFailTime != null) {
                return;
            }
            GroupInfo newGroupInfo = GroupInfo.createByLastLeaderFailTime(oldGroupInfo, new DtTime());
            groups.put(oldGroupInfo.groupId, newGroupInfo);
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
            RaftNode leader = parseLeader(lastReqGroupInfo, suggestLeaderId);
            if (leader != null) {
                return createAndPutGroupInfo(lastReqGroupInfo, leader, false);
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
            if (gi.leader != null && gi.leader.peer.status == PeerStatus.connected
                    && gi.lastLeaderFailTime == null && !force) {
                return CompletableFuture.completedFuture(gi);
            }
            if (gi.leaderFuture != null && !force) {
                return gi.leaderFuture;
            }
            if (gi.lastFindFailTime != null && !force &&
                    System.nanoTime() - gi.lastFindFailTime.createTimeNanos < 1_000_000_000) {
                return DtUtil.failedFuture(new RaftException("find leader fail recently"));
            }
            GroupInfo newGroupInfo = createAndPutGroupInfo(gi, gi.leader, true);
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
            // set new group info, to trigger next find
            GroupInfo newGroupInfo = GroupInfo.createByLastFindFailTime(gi, new DtTime());
            groups.put(gi.groupId, newGroupInfo);
            //noinspection DataFlowIssue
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

    private void processLeaderQueryResult(GroupInfo gi, Iterator<RaftNode> it, QueryStatusResp status,
                                          Throwable ex, RaftNode node) {
        lock.lock();
        try {
            GroupInfo currentGroupInfo = groups.get(gi.groupId);
            if (currentGroupInfo == null) {
                requireNonNull(gi.leaderFuture).completeExceptionally(new RaftException("group id removed: " + gi.groupId));
                return;
            }
            if (currentGroupInfo.serversEpoch != gi.serversEpoch) {
                // group member changed, stop current find process, and wait new find action complete the future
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
                            createAndPutGroupInfo(gi, leader, false);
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

    private void connectToLeaderCallback(GroupInfo gi, RaftNode leader, Throwable e) {
        requireNonNull(gi.leaderFuture);
        lock.lock();
        try {
            GroupInfo currentGroupInfo = groups.get(gi.groupId);
            if (currentGroupInfo == null) {
                requireNonNull(gi.leaderFuture).completeExceptionally(new RaftException("group id removed: " + gi.groupId));
                return;
            }
            if (currentGroupInfo.serversEpoch != gi.serversEpoch) {
                // group member changed, stop current find process, and wait new find action complete the future
                return;
            }
            if (e != null) {
                log.warn("connect to leader {} fail: {}", leader, e.toString());
                RaftException re = new RaftException("connect to leader " + leader + " fail", e);
                // Publish fallback group info before completing the future. The completion callback
                // may re-enter RaftClient immediately and should observe the updated map state.
                GroupInfo newGroupInfo = new GroupInfo(gi.groupId, gi.servers, gi.serversEpoch + 1, null, false);
                groups.put(gi.groupId, newGroupInfo);
                gi.leaderFuture.completeExceptionally(re);
            } else {
                log.info("group {} connected to leader: {}", gi.groupId, leader);
                createAndPutGroupInfo(gi, leader, false);
            }
        } finally {
            lock.unlock();
        }
    }

    private RaftNode parseLeader(GroupInfo groupInfo, int leaderId) {
        for (RaftNode ni : groupInfo.servers) {
            if (ni.nodeId == leaderId) {
                return ni;
            }
        }
        log.warn("leader {} not in group {}", leaderId, groupInfo.groupId);
        return null;
    }
}
