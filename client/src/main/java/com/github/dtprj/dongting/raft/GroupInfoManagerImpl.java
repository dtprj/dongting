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
import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfo.Server;
import com.github.dtprj.dongting.raft.internal.GroupInfoManagerEx;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Manages the client's groups and finds leaders and read servers.
 *
 * @author huangli
 */
final class GroupInfoManagerImpl implements GroupInfoManagerEx {
    private static final DtLog log = DtLogs.getLogger(GroupInfoManager.class);
    static final long READ_SERVER_TTL_MILLIS = 15_000;

    private final RaftClient client;
    private final NioClient nioClient;
    // Watch and lock callers may hold their locks. Never call them synchronously under this lock.
    private final ReentrantLock lock;
    private final ConcurrentHashMap<Integer, GroupInfo> groups = new ConcurrentHashMap<>();

    GroupInfoManagerImpl(RaftClient client, NioClient nioClient, ReentrantLock lock) {
        this.client = client;
        this.nioClient = nioClient;
        this.lock = lock;
    }

    @Override
    public Executor getIoExecutor() {
        return client.ioExecutor;
    }

    @Override
    public void addInternalServerEventListener(ServerEventListener listener) {
        client.internalServerEventListeners.add(listener);
    }

    @Override
    public void removeInternalServerEventListener(ServerEventListener listener) {
        client.internalServerEventListeners.remove(listener);
    }

    @Override
    public <T> void sendControlRequest(RaftNode node, WritePacket request, DecoderCallbackCreator<T> decoder,
                                       DtTime timeout, RpcCallback<T> callback) {
        // Business requests waiting for the control RPC may already hold all permits.
        request.skipPermit = true;
        nioClient.sendRequest(node.peer, request, decoder, timeout, callback);
    }

    @Override
    public <T> void sendControlRequestToLeader(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                               DtTime timeout, RpcCallback<T> callback) {
        request.skipPermit = true;
        client.sendRequest(groupId, request, decoder, timeout, callback, false);
    }

    @Override
    public GroupInfo getGroup(Integer groupId) {
        return groups.get(groupId);
    }

    GroupInfo currentGroup(GroupInfo group) {
        GroupInfo current = groups.get(group.groupId);
        return current != null && current.sameRegistration(group) ? current : null;
    }

    private GroupInfo publish(GroupInfo updated) {
        GroupInfo old = groups.put(updated.groupId, updated);
        if (old != null) {
            // Long-lived snapshots must not retain lookups and their eventual results.
            old.leaderLookup = null;
            old.readLookup = null;
        }
        return updated;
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
        lock.lock();
        try {
            addOrUpdateGroupInLock(groupId, serverIds);
        } finally {
            lock.unlock();
        }
    }

    private void addOrUpdateGroupInLock(int groupId, int[] serverIds) {
        GroupInfo old = groups.get(groupId);
        if (old != null && old.hasSameServerIds(serverIds)) {
            return;
        }
        GroupInfo updated = GroupInfo.forServers(groupId, old, serverIds, client.allNodes);
        for (Server server : updated.servers) {
            RaftNode node = server.node;
            if (node.peer.status == PeerStatus.not_connect) {
                nioClient.connect(node.peer);
            }
        }
        log.info("{} group {}, serverIds={}", old == null ? "add" : "update", groupId, Arrays.toString(serverIds));
        ReadServerLookup readLookup = updated.readLookup;
        publishAndRestartLeaderLookup(updated, !updated.isLeaderHealthy());
        if (readLookup != null) {
            // The leader probe may have published a new snapshot inline.
            GroupInfo current = groups.get(groupId);
            if (current != null && current.sameMembership(updated) && current.readLookup == readLookup) {
                log.info("membership changed, restart shared read server lookup for group {}", groupId);
                readLookup.probeMembers(current);
            }
        }
        if (old != null) {
            client.fireGroupChanged(groupId);
        }
    }

    @Override
    public void removeGroup(int groupId) {
        client.checkStatus();
        lock.lock();
        try {
            GroupInfo group = groups.remove(groupId);
            if (group == null) {
                return;
            }
            log.info("remove group {}", groupId);
            if (group.readLookup != null) {
                log.info("cancel read server lookup for removed group {}", groupId);
                group.readLookup.fail(new NoSuchGroupException(groupId));
                group.readLookup = null;
            }
            if (group.leaderLookup != null) {
                log.info("cancel leader lookup for removed group {}", groupId);
                completeLeaderLookup(group, new NoSuchGroupException(groupId));
            }
            client.fireGroupChanged(groupId);
        } finally {
            lock.unlock();
        }
    }

    boolean isNodeInUseInLock(int nodeId) {
        for (GroupInfo group : groups.values()) {
            if (group.findNode(nodeId) != null) {
                return true;
            }
        }
        return false;
    }

    @Override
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
        return group == null ? client.failedUserFuture(new NoSuchGroupException(groupId))
                : client.toUserFuture(startReadLookup(group, null));
    }

    /** Internal IO callback. A failed node requires a separate lookup that excludes it. */
    @Override
    public void findReadServer(GroupInfo group, RaftNode failed, DtTime deadline,
                               BiConsumer<GroupInfo, Throwable> callback) {
        client.awaitLookup(startReadLookup(group, failed), deadline, group.groupId, false, callback);
    }

    private CompletableFuture<GroupInfo> startReadLookup(GroupInfo group, RaftNode failed) {
        lock.lock();
        try {
            GroupInfo current = currentGroup(group);
            if (current == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(group.groupId));
            }
            if (failed == null && current.readLookup != null) {
                return current.readLookup.result;
            }
            ReadServerLookup lookup = new ReadServerLookup(group.groupId, failed);
            if (failed == null) {
                log.info("start read server lookup for group {}", group.groupId);
                current.readLookup = lookup;
            } else {
                current = markReadServerFailedInLock(current, failed);
                log.info("start read server lookup for group {} excluding node {}", group.groupId, failed.nodeId);
            }
            lookup.probeMembers(current);
            return lookup.result;
        } finally {
            lock.unlock();
        }
    }

    // The IO thread can change peer state even while we hold the RaftClient lock.
    private static final class Candidate {
        static final Comparator<Candidate> ORDER = Comparator.comparingLong((Candidate c) -> c.failureMillis)
                .thenComparingInt(c -> c.connected ? 0 : 1)
                .thenComparingInt(c -> c.retryCount)
                .thenComparingInt(c -> c.leader ? 1 : 0)
                .thenComparingInt(c -> c.cached ? 0 : 1);

        final Server server;
        final long failureMillis;
        final boolean connected;
        final int retryCount;
        final boolean leader;
        final boolean cached;

        Candidate(Server server, GroupInfo group, boolean forRead, long now) {
            this.server = server;
            long lastFailure = server.lastFailureMillis;
            long age = now - lastFailure;
            failureMillis = age >= 0 && age < 60_000 ? lastFailure : 0;
            RaftNode node = server.node;
            connected = node.peer.status == PeerStatus.connected;
            retryCount = node.peer.connectRetryCount;
            leader = forRead && node == group.leader;
            cached = forRead && node == group.readServer;
        }
    }

    private static List<Candidate> orderedCandidates(GroupInfo group, boolean forRead) {
        List<Candidate> candidates = new ArrayList<>(group.serverCount());
        long now = System.currentTimeMillis();
        for (Server server : group.servers) {
            candidates.add(new Candidate(server, group, forRead, now));
        }
        Collections.shuffle(candidates);
        candidates.sort(Candidate.ORDER);
        return candidates;
    }

    final class ReadServerLookup {
        private final int groupId;
        private final RaftNode failed;
        private final CallbackFuture<GroupInfo> result = new CallbackFuture<>(client.ioExecutor);
        private boolean finished;

        ReadServerLookup(int groupId, RaftNode failed) {
            this.groupId = groupId;
            this.failed = failed;
        }

        // caller holds the RaftClient lock
        private void probeMembers(GroupInfo current) {
            try {
                List<Candidate> candidates = orderedCandidates(current, true);
                if (failed != null) {
                    candidates.removeIf(c -> c.server.node == failed || c.failureMillis != 0);
                }
                probeNext(current, candidates.iterator());
            } catch (Throwable e) {
                unexpectedFailure(e);
            }
        }

        private void probeNext(GroupInfo group, Iterator<Candidate> candidates) {
            if (!candidates.hasNext()) {
                log.warn("can't find read server for group {}", groupId);
                fail(new RaftException("no readable replica for group " + groupId));
                return;
            }
            Server server = candidates.next().server;
            client.queryRaftServerStatus(server.node, groupId, client.createProbeTimeout(), (packet, ex) ->
                    onResponse(group, candidates, server, packet == null ? null : packet.getBody(), ex));
        }

        private void onResponse(GroupInfo group, Iterator<Candidate> candidates, Server server,
                                QueryStatusResp resp, Throwable ex) {
            lock.lock();
            try {
                if (finished) {
                    log.info("ignore late read server response, groupId={}, nodeId={}", groupId, server.node.nodeId);
                    return;
                }
                GroupInfo current = currentGroup(group);
                if (current == null) {
                    log.info("discard read server response for removed group {}, nodeId={}", groupId, server.node.nodeId);
                    fail(new NoSuchGroupException(groupId));
                } else {
                    handleResponse(current, group, candidates, server, resp, ex);
                }
            } catch (Throwable e) {
                unexpectedFailure(e);
            } finally {
                lock.unlock();
            }
        }

        private void handleResponse(GroupInfo current, GroupInfo group, Iterator<Candidate> candidates, Server server,
                                    QueryStatusResp resp, Throwable ex) {
            RaftNode node = server.node;
            boolean sameMembers = current.sameMembership(group);
            // A ready reply already in flight is useful if the node is still a member.
            if (ex == null && resp != null && resp.isReadyForLocalRead()) {
                Server member = sameMembers ? server : current.server(node);
                if (member != null) {
                    member.readRefreshMillis = System.currentTimeMillis();
                    GroupInfo selected = current.readCache == member ? current : publish(current.withReadServer(member));
                    log.info("read server selected, groupId={}, nodeId={}", groupId, node.nodeId);
                    finish(selected, null);
                    return;
                }
            }
            Throwable cause = ex == null ? null : DtUtil.rootCause(ex);
            boolean expired = cause instanceof NetTimeoutBeforeSendException;
            boolean clientError = !expired && RaftClient.isClientRpcError(cause);
            if (!expired && !clientError) {
                current = markReadServerFailedInLock(current, node);
            }
            if (!sameMembers) {
                log.info("discard read probe for old membership, groupId={}, nodeId={}", groupId, node.nodeId);
                if (failed != null) {
                    log.info("restart read server lookup for group {} excluding node {}", groupId, failed.nodeId);
                    probeMembers(current);
                }
                return; // Membership updates already restart shared lookups.
            }
            if (clientError) {
                log.warn("read server lookup failed for group {} on node {}: {}", groupId, node.nodeId, cause.toString());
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

        private void unexpectedFailure(Throwable ex) {
            log.error("find read server failed, groupId={}", groupId, ex);
            fail(ex);
        }

        private void fail(Throwable ex) {
            finish(null, ex);
        }

        private void finish(GroupInfo selected, Throwable ex) {
            finished = true;
            if (failed == null) {
                GroupInfo current = groups.get(groupId);
                if (current != null && current.readLookup == this) {
                    current.readLookup = null;
                }
            }
            result.call(selected, ex);
        }
    }

    @Override
    public void refreshReadServer(GroupInfo group, RaftNode node) {
        GroupInfo current = currentGroup(group);
        if (current != null && node != null && current.readServer == node) {
            current.readCache.readRefreshMillis = System.currentTimeMillis();
        }
    }

    @Override
    public void markReadServerFailed(GroupInfo group, RaftNode node) {
        lock.lock();
        try {
            GroupInfo current = currentGroup(group);
            if (current != null && group.contains(node)) {
                markReadServerFailedInLock(current, node);
            }
        } finally {
            lock.unlock();
        }
    }

    private GroupInfo markReadServerFailedInLock(GroupInfo current, RaftNode node) {
        Server server = current.server(node);
        if (server != null) {
            server.lastFailureMillis = System.currentTimeMillis();
            if (current.readCache == server) {
                log.warn("read server failed, groupId={}, nodeId={}", current.groupId, node.nodeId);
                return publish(current.withReadServer(null));
            }
        }
        return current;
    }

    void updateFirstLeaderFailTime(GroupInfo group) {
        lock.lock();
        try {
            GroupInfo current = currentGroup(group);
            if (current == null || current.leaderVersion != group.leaderVersion || group.leader == null) {
                return;
            }
            long now = System.currentTimeMillis();
            current.server(current.leader).lastFailureMillis = now;
            if (current.firstFailMillis == 0) {
                current.firstFailMillis = now;
            }
        } finally {
            lock.unlock();
        }
    }

    // Always update routing, but return a retry target only for a confirmed rejection.
    GroupInfo updateLeaderFromExtra(byte[] extra, GroupInfo lastReqGroupInfo) {
        int suggestedId = 0;
        boolean retryable;
        Map<String, String> fields = RaftExtra.parse(extra);
        String leaderId = fields.get(RaftExtra.LEADER_ID);
        if (leaderId != null) {
            try {
                suggestedId = Integer.parseInt(leaderId);
            } catch (NumberFormatException e) {
                log.error("receive NOT_RAFT_LEADER with invalid new leader, groupId={}",
                        lastReqGroupInfo.groupId);
            }
        }
        retryable = Boolean.parseBoolean(fields.get(RaftExtra.RETRYABLE));
        GroupInfo updated = updateLeaderFromHint(suggestedId, lastReqGroupInfo);
        return retryable ? updated : null;
    }

    private GroupInfo updateLeaderFromHint(int suggestedId, GroupInfo lastReqGroupInfo) {
        lock.lock();
        try {
            GroupInfo current = currentGroup(lastReqGroupInfo);
            if (current == null) {
                return null;
            }
            if (current.leaderVersion != lastReqGroupInfo.leaderVersion) {
                return current.leader != null && current.leader != lastReqGroupInfo.leader
                        && current.leader.nodeId == suggestedId ? current : null;
            }
            RaftNode leader = suggestedId > 0 ? parseLeader(current, suggestedId) : null;
            if (leader != null && leader != lastReqGroupInfo.leader) {
                log.info("leader redirected, groupId={}, oldLeader={}, newLeader={}",
                        current.groupId, current.leader == null ? null : current.leader.nodeId, leader.nodeId);
                return acceptLeader(current, leader);
            }
            if (current.leader != null) {
                log.warn("receive NOT_RAFT_LEADER without a usable redirect, groupId={}, nodeId={}",
                        current.groupId, current.leader.nodeId);
                publishAndRestartLeaderLookup(current.withLeader(null), false);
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
        return group == null ? client.failedUserFuture(new NoSuchGroupException(groupId))
                : client.toUserFuture(updateLeaderInfo(group, true));
    }

    CompletableFuture<GroupInfo> updateLeaderInfo(GroupInfo group, boolean force) {
        lock.lock();
        try {
            GroupInfo current = currentGroup(group);
            if (current == null) {
                return DtUtil.failedFuture(new NoSuchGroupException(group.groupId));
            }
            if (!force && current.isLeaderHealthy()) {
                return CompletableFuture.completedFuture(current);
            }
            if (current.leaderLookup != null) {
                return current.leaderLookup.result;
            }
            if (!force && current.lastFindLeaderFailMillis != 0) {
                long age = System.currentTimeMillis() - current.lastFindLeaderFailMillis;
                if (age >= 0 && age < 1_000) {
                    return DtUtil.failedFuture(new RaftException("find leader fail recently"));
                }
            }
            GroupInfo updated = prepareLeaderLookup(current);
            if (updated != current) {
                publish(updated);
            }
            return updated.leaderLookup.start(updated);
        } finally {
            lock.unlock();
        }
    }

    private void publishAndRestartLeaderLookup(GroupInfo updated, boolean probeIfIdle) {
        if (updated.leaderLookup != null || probeIfIdle) {
            updated = prepareLeaderLookup(updated);
        }
        publish(updated);
        if (updated.leaderLookup != null) {
            updated.leaderLookup.start(updated);
        }
    }

    private GroupInfo prepareLeaderLookup(GroupInfo current) {
        log.info("{} leader lookup for group {}", current.leaderLookup == null ? "start" : "restart", current.groupId);
        // Ignore feedback from requests sent before this lookup, even for the same leader.
        if (current.leader != null) {
            current = current.renewLeaderVersion();
        }
        current.leaderLookup = new LeaderLookup(current);
        current.lastFindLeaderFailMillis = 0;
        return current;
    }

    private GroupInfo acceptLeader(GroupInfo current, RaftNode leader) {
        GroupInfo updated = publish(current.withLeader(leader));
        completeLeaderLookup(updated, null);
        return updated;
    }

    private void completeLeaderLookup(GroupInfo updated, Throwable ex) {
        LeaderLookup lookup = updated.leaderLookup;
        if (lookup != null) {
            updated.leaderLookup = null;
            client.ioExecutor.execute(() -> lookup.result.finish(ex == null ? updated : null, ex));
        }
    }

    // CompletableFuture does not resume independent waiters in registration order.
    static final class LeaderFuture extends CallbackFuture<GroupInfo> {
        private List<BiConsumer<GroupInfo, Throwable>> waiters = new ArrayList<>();

        synchronized boolean tryAddWaiter(BiConsumer<GroupInfo, Throwable> callback) {
            if (waiters == null) {
                return false;
            }
            waiters.add(callback);
            return true;
        }

        private void finish(GroupInfo group, Throwable ex) {
            call(group, ex);
            List<BiConsumer<GroupInfo, Throwable>> pending;
            synchronized (this) {
                pending = waiters;
                waiters = null;
            }
            for (BiConsumer<GroupInfo, Throwable> callback : pending) {
                try {
                    callback.accept(group, ex);
                } catch (Throwable e) {
                    BugLog.log("leader lookup callback failed", e);
                }
            }
        }
    }

    final class LeaderLookup {
        private final int groupId;
        private final LeaderFuture result;
        private final Iterator<Candidate> candidates;
        private Set<RaftNode> stoppedNodes = Collections.emptySet();
        private boolean loggedStoppedHint;

        LeaderLookup(GroupInfo group) {
            groupId = group.groupId;
            // A routing change replaces the probe, not the waiters.
            result = group.leaderLookup == null ? new LeaderFuture() : group.leaderLookup.result;
            candidates = orderedCandidates(group, false).iterator();
        }

        // caller holds the RaftClient lock
        private CompletableFuture<GroupInfo> start(GroupInfo current) {
            try {
                probeNext(current); // may complete inline
            } catch (Throwable e) {
                log.error("start leader lookup failed, groupId={}", groupId, e);
                failIfCurrent(e);
            }
            return result;
        }

        private void probeNext(GroupInfo current) {
            if (!candidates.hasNext()) {
                log.warn("can't find leader for group {}", groupId);
                GroupInfo updated = publish(current.withLeader(null));
                updated.lastFindLeaderFailMillis = System.currentTimeMillis();
                completeLeaderLookup(updated, new RaftException("can't find leader for group " + groupId));
                return;
            }
            Server server = candidates.next().server;
            client.queryRaftServerStatus(server.node, groupId, client.createProbeTimeout(), (packet, ex) ->
                    runInLock(server.node, group ->
                            handleResponse(group, server, packet == null ? null : packet.getBody(), ex)));
        }

        private void runInLock(RaftNode node, Consumer<GroupInfo> step) {
            lock.lock();
            try {
                GroupInfo current = groups.get(groupId);
                if (current == null || current.leaderLookup != this) {
                    log.info("ignore stale leader lookup callback, groupId={}, nodeId={}", groupId, node.nodeId);
                    return;
                }
                step.accept(current);
            } catch (Throwable e) {
                BugLog.log("find leader for group " + groupId + " failed", e);
                failIfCurrent(e);
            } finally {
                lock.unlock();
            }
        }

        private void failIfCurrent(Throwable e) {
            GroupInfo current = groups.get(groupId);
            if (current != null && current.leaderLookup == this) {
                completeLeaderLookup(current, e);
            }
        }

        private void handleResponse(GroupInfo current, Server server, QueryStatusResp status, Throwable ex) {
            RaftNode node = server.node;
            if (ex != null) {
                Throwable cause = DtUtil.rootCause(ex);
                if (!(cause instanceof NetTimeoutBeforeSendException)) {
                    if (cancelOnClientError(current, node, cause)) {
                        return;
                    }
                    server.lastFailureMillis = System.currentTimeMillis();
                    if (isStopResponse(cause)) {
                        markStopped(node);
                    }
                }
                log.warn("query leader from {} for group {} failed: {}", node, groupId, ex.toString());
            } else if (status == null) {
                log.error("null leader query result from {} for group {}", node, groupId);
            } else if (status.isStopped()) {
                server.lastFailureMillis = System.currentTimeMillis();
                markStopped(node);
                log.info("group {} is stopped on node {}", groupId, node.nodeId);
            } else if (status.leaderId < 0) {
                log.error("node {} reported invalid leader {} for group {}", node.nodeId, status.leaderId, groupId);
            } else if (status.leaderId == 0) {
                log.info("node {} has no leader for group {}", node.nodeId, groupId);
            } else {
                RaftNode leader = parseLeader(current, status.leaderId);
                if (leader != null) {
                    if (!stoppedNodes.contains(leader)) {
                        connectToLeader(current, leader);
                        return;
                    }
                    if (!loggedStoppedHint) {
                        loggedStoppedHint = true;
                        log.info("ignore leader hint from node {}: node {} reported group {} unavailable",
                                node.nodeId, leader.nodeId, groupId);
                    }
                }
            }
            probeNext(current);
        }

        private void markStopped(RaftNode node) {
            if (stoppedNodes.isEmpty()) {
                stoppedNodes = new HashSet<>(4);
            }
            stoppedNodes.add(node);
        }

        private void connectToLeader(GroupInfo current, RaftNode leader) {
            if (leader.peer.status == PeerStatus.connected) {
                handleConnect(current, leader, null);
                return;
            }
            log.info("connecting to leader {} for group {}", leader, groupId);
            try {
                nioClient.connect(leader.peer).whenComplete((v, ex) ->
                        runInLock(leader, group -> handleConnect(group, leader, ex)));
            } catch (Exception e) {
                handleConnect(current, leader, e);
            }
        }

        private void handleConnect(GroupInfo current, RaftNode leader, Throwable ex) {
            if (ex == null) {
                log.info("group {} connected to leader: {}", groupId, leader);
                acceptLeader(current, leader);
            } else if (!cancelOnClientError(current, leader, DtUtil.rootCause(ex))) {
                current.server(leader).lastFailureMillis = System.currentTimeMillis();
                log.warn("connect to leader {} for group {} failed: {}", leader, groupId, ex.toString());
                GroupInfo updated = publish(current.withLeader(null));
                completeLeaderLookup(updated, new RaftException("connect to leader " + leader + " fail", ex));
            }
        }

        private boolean cancelOnClientError(GroupInfo current, RaftNode node, Throwable cause) {
            if (!RaftClient.isClientRpcError(cause)) {
                return false;
            }
            log.warn("leader lookup failed for group {} on node {}: {}", groupId, node.nodeId, cause.toString());
            completeLeaderLookup(current, cause);
            return true;
        }
    }

    private static boolean isStopResponse(Throwable cause) {
        if (!(cause instanceof NetCodeException)) {
            return false;
        }
        int code = ((NetCodeException) cause).getCode();
        return code == CmdCodes.RAFT_GROUP_NOT_FOUND || code == CmdCodes.RAFT_GROUP_STOPPED
                || code == CmdCodes.RAFT_GROUP_ERROR || code == CmdCodes.STOPPING;
    }

    private static RaftNode parseLeader(GroupInfo groupInfo, int leaderId) {
        RaftNode leader = groupInfo.findNode(leaderId);
        if (leader == null) {
            log.warn("leader {} not in group {}", leaderId, groupInfo.groupId);
        }
        return leader;
    }
}
