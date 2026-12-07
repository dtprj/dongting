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
package com.github.dtprj.dongting.dtkv;

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.ChannelListener;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NetPermitException;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.RaftServerEventPush;
import com.github.dtprj.dongting.raft.ServerEventListener;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * @author huangli
 */
public class WatchManager implements ChannelListener, ServerEventListener {
    private static final DtLog log = DtLogs.getLogger(WatchManager.class);

    private final RaftClient raftClient;
    private final GroupInfoManagerImpl groupInfoManager;
    private final Supplier<Boolean> stopped;
    private final long heartbeatIntervalMillis;
    private final long reRegisterJitterMillis;
    private final long permitRetryMillis;

    private final ReentrantLock lock = new ReentrantLock();
    private final HashMap<Integer, GroupWatches> watches = new HashMap<>();

    private KeyWatch notifyQueueHead;
    private KeyWatch notifyQueueTail;

    private Executor userExecutor;
    private KvListener listener;
    private boolean listenerTaskStart;

    private static class GroupWatches {
        final int groupId;
        final HashMap<ByteArray, KeyWatch> watches = new HashMap<>();
        GroupInfo group;
        RaftNode server;
        int generation;
        boolean busy;
        boolean needSync;
        boolean syncAll;
        boolean needCheckServer;
        boolean permitRetryPending;

        boolean removedFromMap;
        ScheduledFuture<?> scheduledFuture;

        GroupWatches(GroupInfo group) {
            this.groupId = group.groupId;
            this.group = group;
        }
    }

    static class KeyWatch {
        private final ByteArray key;
        private final GroupWatches gw;

        private boolean needRegister = true;
        private boolean needRemove;

        private long raftIndex;

        private WatchEvent event;
        private KeyWatch next;

        private KeyWatch(ByteArray key, GroupWatches gw) {
            this.key = key;
            this.gw = gw;
        }
    }

    protected WatchManager(KvClient kvClient, Supplier<Boolean> stopped, long heartbeatIntervalMillis,
                           long reRegisterJitterMillis, long permitRetryMillis) {
        this.raftClient = kvClient.getRaftClient();
        this.groupInfoManager = (GroupInfoManagerImpl) raftClient.getGroupInfoManager();
        this.stopped = stopped;
        this.heartbeatIntervalMillis = heartbeatIntervalMillis;
        this.reRegisterJitterMillis = reRegisterJitterMillis;
        this.permitRetryMillis = permitRetryMillis;
    }

    private void checkKeys(byte[][] keys) {
        Objects.requireNonNull(keys);
        for (byte[] key : keys) {
            Objects.requireNonNull(key);
            int c = KvClient.checkKey(key, KvClientConfig.MAX_KEY_SIZE, false, true);
            if (c != KvCodes.SUCCESS) {
                throw new IllegalArgumentException(KvCodes.toStr(c));
            }
        }
    }

    private GroupInfo requireGroup(int groupId) {
        GroupInfo group = groupInfoManager.getGroup(groupId);
        if (group == null) {
            throw new RaftException("group not found: " + groupId);
        }
        return group;
    }

    /**
     * Note: Watch notifications provide eventual consistency guarantees. Multiple changes to the same key
     * may be coalesced into a single notification.
     * <p>
     * After call addWatch, the server may push watch notification immediately for current value of
     * the keys.
     */
    public void addWatch(int groupId, byte[]... keys) {
        checkKeys(keys);
        lock.lock();
        try {
            GroupWatches gw = watches.get(groupId);
            GroupInfo group = requireGroup(groupId);
            int size = gw == null ? 0 : gw.watches.size();
            if (size + keys.length > WatchReq.MAX_SYNC_KEYS) {
                throw new IllegalArgumentException("too many watches: " + (size + keys.length));
            }
            if (gw == null) {
                gw = new GroupWatches(group);
                watches.put(groupId, gw);
                submitCheckTask(gw);
            }
            for (byte[] k : keys) {
                ByteArray key = new ByteArray(k);
                KeyWatch w = gw.watches.get(key);
                if (w == null || w.needRemove) {
                    w = new KeyWatch(key, gw);
                    gw.watches.put(key, w);
                    gw.needSync = true;
                }
            }
            if (gw.needSync) {
                syncGroupInLock(gw);
            }
        } finally {
            lock.unlock();
        }
    }

    private void submitCheckTask(GroupWatches gw) {
        dispatchToExecutor(() -> {
            lock.lock();
            try {
                if (gw.removedFromMap) {
                    return;
                }
                gw.needCheckServer = true;
                syncGroupInLock(gw);
                if (!gw.removedFromMap && !stopped.get()) {
                    gw.scheduledFuture = DtUtil.SCHEDULED_SERVICE.schedule(() -> submitCheckTask(gw),
                            heartbeatIntervalMillis, TimeUnit.MILLISECONDS);
                }
            } finally {
                lock.unlock();
            }
        });
    }

    // io thread: the lock may be held by a thread blocking on out permits, so dispatch; jitter spreads mass re-register
    @Override
    public void onDisconnected(DtChannel dtc) {
        Peer peer = dtc.getPeer();
        dispatchToExecutor(() -> {
            lock.lock();
            try {
                if (stopped.get()) {
                    return;
                }
                for (GroupWatches gw : new ArrayList<>(watches.values())) {
                    if (gw.server != null && gw.server.peer == peer) {
                        log.info("server disconnected, re-register watches, groupId={}, remote={}",
                                gw.groupId, peer.endPoint);
                        findWatchServerInLock(gw);
                    }
                }
            } catch (Throwable e) {
                log.error("re-register watches after disconnect failed", e);
            } finally {
                lock.unlock();
            }
        }, reRegisterJitterMillis <= 0 ? 0 : ThreadLocalRandom.current().nextLong(reRegisterJitterMillis));
    }

    // biz executor thread: the watched server or group is stopping, re-register watches on another server;
    // jitter spreads mass re-register, same as onDisconnected
    @Override
    public void onServerEvent(RaftServerEventPush ev) {
        if (ev.eventType != RaftServerEventPush.EVENT_SERVER_STOP
                && ev.eventType != RaftServerEventPush.EVENT_GROUP_STOP) {
            log.warn("ignore unknown server event, groupId={}, eventType={}, nodeId={}",
                    ev.groupId, ev.eventType, ev.nodeId);
            return;
        }
        boolean serverStop = ev.eventType == RaftServerEventPush.EVENT_SERVER_STOP;
        dispatchToExecutor(() -> {
            lock.lock();
            try {
                if (stopped.get()) {
                    return;
                }
                for (GroupWatches gw : new ArrayList<>(watches.values())) {
                    if (gw.server == null || gw.server.nodeId != ev.nodeId) {
                        continue;
                    }
                    if (!serverStop && gw.groupId != ev.groupId) {
                        continue;
                    }
                    log.info("server event received, re-register watches, groupId={}, eventType={}, nodeId={}, remote={}",
                            gw.groupId, ev.eventType, ev.nodeId, gw.server.peer.endPoint);
                    findWatchServerInLock(gw);
                }
            } catch (Throwable e) {
                log.error("re-register watches after server event failed", e);
            } finally {
                lock.unlock();
            }
        }, reRegisterJitterMillis <= 0 ? 0 : ThreadLocalRandom.current().nextLong(reRegisterJitterMillis));
    }

    @Override
    public void onGroupChanged(int groupId) {
        lock.lock();
        try {
            GroupWatches gw = watches.get(groupId);
            if (gw != null) {
                syncGroupInLock(gw);
            }
        } finally {
            lock.unlock();
        }
    }

    // called in io thread; watches lost their server when all servers were unreachable,
    // re-attach when a server of the group becomes reachable again
    @Override
    public void onConnected(DtChannel dtc) {
        Peer peer = dtc.getPeer();
        dispatchToExecutor(() -> {
            lock.lock();
            try {
                if (stopped.get()) {
                    return;
                }
                for (GroupWatches gw : new ArrayList<>(watches.values())) {
                    if (gw.server == null && gw.needSync && groupContainsPeer(gw.groupId, peer)) {
                        log.info("server connected, re-attach watches, groupId={}, remote={}",
                                gw.groupId, peer.endPoint);
                        syncGroupInLock(gw);
                    }
                }
            } catch (Throwable e) {
                log.error("re-attach watches after reconnect failed", e);
            } finally {
                lock.unlock();
            }
        });
    }

    private boolean groupContainsPeer(int groupId, Peer peer) {
        GroupInfo gi = groupInfoManager.getGroup(groupId);
        if (gi != null) {
            for (GroupInfo.Server s : gi.servers) {
                if (s.node.peer == peer) {
                    return true;
                }
            }
        }
        return false;
    }

    // callbacks complete in io thread; defer so the io thread never blocks on the lock
    private <T> RpcCallback<T> defer(RpcCallback<T> c) {
        return (frame, ex) -> dispatchToExecutor(() -> c.call(frame, ex));
    }

    // at most one pending retry per group; skip it if the next heartbeat fires sooner
    private void schedulePermitRetry(GroupWatches gw) {
        if (permitRetryMillis <= 0 || gw.removedFromMap) {
            return;
        }
        if (gw.permitRetryPending) {
            return;
        }
        ScheduledFuture<?> sf = gw.scheduledFuture;
        if (sf != null && sf.getDelay(TimeUnit.MILLISECONDS) < permitRetryMillis) {
            return;
        }
        gw.permitRetryPending = true;
        dispatchToExecutor(() -> {
            lock.lock();
            try {
                gw.permitRetryPending = false;
                syncGroupInLock(gw);
            } finally {
                lock.unlock();
            }
        }, permitRetryMillis);
    }

    private void dispatchToExecutor(Runnable r) {
        dispatchToExecutor(r, 0);
    }

    private void dispatchToExecutor(Runnable r, long delayMillis) {
        if (stopped.get()) {
            return;
        }
        if (delayMillis > 0) {
            DtUtil.SCHEDULED_SERVICE.schedule(() -> dispatchToExecutor(r), delayMillis, TimeUnit.MILLISECONDS);
            return;
        }
        raftClient.executeInBizExecutor(r);
    }

    public void removeWatch(int groupId, byte[]... keys) {
        checkKeys(keys);
        lock.lock();
        try {
            requireGroup(groupId);
            GroupWatches gw = watches.get(groupId);
            if (gw == null) {
                return;
            }
            for (byte[] k : keys) {
                ByteArray key = new ByteArray(k);
                KeyWatch w = gw.watches.get(key);
                if (w != null) {
                    w.needRemove = true;
                    gw.needSync = true;
                }
            }
            if (gw.needSync) {
                syncGroupInLock(gw);
            }
        } finally {
            lock.unlock();
        }
    }

    private void syncGroupInLock(GroupWatches gw) {
        try {
            if (stopped.get()) {
                gw.busy = false;
                return;
            }
            if (gw.removedFromMap) {
                return;
            }
            GroupInfo gi = groupInfoManager.getGroup(gw.groupId);
            if (gi == null) {
                removeGroupWatches(gw);
                return;
            }
            if (gi.servers != gw.group.servers) {
                gw.group = gi;
                // a server still in the list keeps serving, in-flight requests stay valid
                if (gw.server == null || !gi.contains(gw.server)) {
                    gw.server = null;
                    gw.busy = false;
                }
            }
            if (gw.busy) {
                return;
            }
            if (gw.server == null || gw.server.peer.status != PeerStatus.connected) {
                findWatchServerInLock(gw);
            } else if (gw.needCheckServer) {
                // periodic query (ping), ensure server status and prevent server remove idle client
                gw.busy = true;
                checkWatchStatus(gw);
            } else if (gw.needSync) {
                gw.busy = true;
                syncGroupInLock0(gw);
            }
        } catch (Throwable e) {
            log.error("sync watches failed, groupId={}", gw.groupId, e);
            gw.busy = false;
        }
    }

    // onGroupChanged is async, a callback may run before gw.group is refreshed
    private boolean serversChanged(GroupWatches gw) {
        GroupInfo current = groupInfoManager.getGroup(gw.groupId);
        return current == null || current.servers != gw.group.servers;
    }

    // in-flight callbacks hold busy
    private boolean isStaleRequest(GroupWatches gw, int generation) {
        return stopped.get() || !gw.busy || gw.removedFromMap || generation != gw.generation;
    }

    private void syncGroupInLock0(GroupWatches gw) {
        List<ByteArray> keys;
        long[] knownRaftIndexes;
        if (gw.syncAll) {
            for (Iterator<KeyWatch> it = gw.watches.values().iterator(); it.hasNext(); ) {
                KeyWatch w = it.next();
                if (w.needRemove) {
                    it.remove();
                } else {
                    w.needRegister = false;
                }
            }
            keys = new ArrayList<>(gw.watches.size());
            knownRaftIndexes = new long[gw.watches.size()];
            int i = 0;
            for (KeyWatch w : gw.watches.values()) {
                keys.add(w.key);
                knownRaftIndexes[i++] = w.raftIndex;
            }
        } else {
            LinkedList<KeyWatch> list = new LinkedList<>();
            for (Iterator<KeyWatch> it = gw.watches.values().iterator(); it.hasNext(); ) {
                KeyWatch w = it.next();
                if (w.needRemove) {
                    it.remove();
                    list.add(w);
                } else if (w.needRegister) {
                    list.add(w);
                }
            }
            keys = new ArrayList<>(list.size());
            knownRaftIndexes = new long[list.size()];
            int i = 0;
            for (KeyWatch w : list) {
                keys.add(w.key);
                knownRaftIndexes[i++] = w.needRemove ? -1 : w.raftIndex;
                w.needRegister = false;
            }
        }
        gw.needSync = false;
        boolean syncAll = gw.syncAll;
        gw.syncAll = false;
        if (gw.watches.isEmpty()) {
            removeGroupWatches(gw);
        }
        sendSyncReq(gw, syncAll, keys, knownRaftIndexes);
    }

    private boolean hasActiveWatches(GroupWatches gw) {
        for (KeyWatch kw : gw.watches.values()) {
            if (!kw.needRemove) {
                return true;
            }
        }
        return false;
    }

    // Watches not sent yet are not expected on the server.
    private static int registeredWatchCount(GroupWatches gw) {
        int count = 0;
        for (KeyWatch w : gw.watches.values()) {
            if (!w.needRemove && !w.needRegister) {
                count++;
            }
        }
        return count;
    }

    private void sendSyncReq(GroupWatches gw, boolean syncAll, List<ByteArray> keys, long[] knownRaftIndexes) {
        RaftNode server = gw.server;
        int generation = gw.generation;
        RpcCallback<Void> c = (frame, ex) -> {
            lock.lock();
            try {
                if (gw.busy && serversChanged(gw)) {
                    syncGroupInLock(gw);
                }
                if (isStaleRequest(gw, generation)) {
                    return;
                }
                if (ex != null) {
                    if (ex instanceof NetPermitException) {
                        // client-wide permit exhaustion, not a server failure: keep server, retry later
                        log.warn("sync watches not sent, no permit, groupId={}, remote={}, retry in {}ms",
                                gw.groupId, server.peer.endPoint, permitRetryMillis);
                        gw.needSync = true;
                        gw.syncAll = true;
                        gw.busy = false;
                        schedulePermitRetry(gw);
                        return;
                    }
                    log.warn("sync watches failed, groupId={}, remote={}, ex={}",
                            gw.groupId, server.peer.endPoint, ex.toString());
                    if (RaftClient.isClientRpcError(ex)) {
                        gw.needSync = true;
                        gw.syncAll = true;
                        gw.busy = false;
                        return;
                    }
                    findWatchServerInLock(gw);
                    return;
                } else if (frame.bizCode == KvCodes.INSTALL_SNAPSHOT) {
                    // transient failure, re-register on another server
                    log.warn("sync watches failed, groupId={}, remote={}, bizCode={}",
                            gw.groupId, server.peer.endPoint, KvCodes.toStr(frame.bizCode));
                    findWatchServerInLock(gw);
                    return;
                } else if (frame.bizCode != KvCodes.SUCCESS) {
                    // persistent error: no immediate retry, the heartbeat count check retries slowly
                    log.error("sync watches rejected, groupId={}, remote={}, bizCode={}",
                            gw.groupId, server.peer.endPoint, KvCodes.toStr(frame.bizCode));
                }
                gw.busy = false;
                if (gw.needSync) {
                    syncGroupInLock(gw);
                }
            } catch (Throwable e) {
                log.error("", e);
                gw.busy = false;
            } finally {
                lock.unlock();
            }
        };
        WatchReq req = new WatchReq(gw.groupId, syncAll, keys, knownRaftIndexes);
        sendSyncReq(server, req, defer(c));
    }

    protected void sendSyncReq(RaftNode n, WatchReq req, RpcCallback<Void> c) {
        EncodableBodyWritePacket packet = new EncodableBodyWritePacket(req);
        packet.command = Commands.DTKV_SYNC_WATCH;
        // fail fast on permit exhaustion, the caller may hold the lock
        packet.acquirePermitNoWait = true;
        raftClient.getNioClient().sendRequest(n.peer, packet,
                DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, raftClient.createDefaultTimeout(), c);
    }

    private void removeGroupWatches(GroupWatches gw) {
        log.info("group {} removed", gw.groupId);
        GroupWatches gwInMap = watches.get(gw.groupId);
        if (gwInMap == gw) {
            watches.remove(gw.groupId);
        }
        gw.removedFromMap = true;
        gw.busy = false;
        if (gw.scheduledFuture != null) {
            gw.scheduledFuture.cancel(false);
            gw.scheduledFuture = null;
        }

        // Clean up notification queue for this group
        KeyWatch prev = null;
        KeyWatch current = notifyQueueHead;
        while (current != null) {
            if (current.gw == gw) {
                // Remove current from the queue
                if (prev == null) {
                    notifyQueueHead = current.next;
                } else {
                    prev.next = current.next;
                }
                if (current == notifyQueueTail) {
                    notifyQueueTail = prev;
                }
                KeyWatch toRemove = current;
                current = current.next;
                toRemove.event = null;
                toRemove.next = null; // Clean up reference
            } else {
                prev = current;
                current = current.next;
            }
        }

        // Release key map for this group
        gw.watches.clear();
    }

    private void findWatchServerInLock(GroupWatches gw) {
        GroupInfo gi = gw.group;
        // A non-null server is the one that just failed.
        RaftNode failed = gw.server;
        gw.server = null;
        if (!hasActiveWatches(gw)) {
            removeGroupWatches(gw);
            if (failed != null) {
                raftClient.executeInBizExecutor(() -> groupInfoManager.markReadServerFailed(gi, failed));
            }
            return;
        }
        int generation = ++gw.generation;
        gw.busy = true;
        gw.needSync = true;
        gw.syncAll = true;
        if (failed == null) {
            GroupInfo current = groupInfoManager.getGroup(gw.groupId);
            if (current != null && current.servers == gi.servers) {
                gw.server = groupInfoManager.getCachedReadServer(current);
            }
            if (gw.server != null) {
                gw.busy = false;
                syncGroupInLock(gw);
                return;
            }
        }
        CompletableFuture<GroupInfo> f = findReadServer(gi, failed);
        // the future may already be complete, Async keeps the callback off the caller's lock
        f.whenCompleteAsync((selected, ex) -> {
            lock.lock();
            try {
                if (gw.busy && serversChanged(gw)) {
                    syncGroupInLock(gw);
                }
                if (isStaleRequest(gw, generation)) {
                    return;
                }
                gw.busy = false;
                if (ex instanceof NetPermitException) {
                    schedulePermitRetry(gw);
                } else if (ex != null) {
                    log.warn("no read server found for group {}: {}", gi.groupId, ex.toString());
                } else {
                    gw.server = selected.readServer;
                    gw.needCheckServer = false;
                    syncGroupInLock(gw);
                }
            } catch (Throwable e) {
                log.error("find watch server failed, groupId={}", gi.groupId, e);
                gw.busy = false;
            } finally {
                lock.unlock();
            }
        }, raftClient::executeInBizExecutor);
    }

    CompletableFuture<GroupInfo> findReadServer(GroupInfo group, RaftNode failed) {
        return groupInfoManager.findReadServer(group, failed, n -> queryReadServerStatus(n, group.groupId));
    }

    private CompletableFuture<QueryStatusResp> queryReadServerStatus(RaftNode n, int groupId) {
        CompletableFuture<KvStatusResp> f = new CompletableFuture<>();
        sendQueryStatusReq(n, groupId, raftClient.createProbeTimeout(), RpcCallback.fromUnwrapFuture(f));
        return f.thenApply(resp -> resp == null || resp.watchCount < 0 ? null : resp.raftServerStatus);
    }

    private void checkWatchStatus(GroupWatches gw) {
        int generation = gw.generation;
        sendQueryStatusReq(gw.server, gw.groupId, raftClient.createDefaultTimeout(), defer((frame, ex) -> {
            lock.lock();
            try {
                if (gw.busy && serversChanged(gw)) {
                    syncGroupInLock(gw);
                }
                if (isStaleRequest(gw, generation)) {
                    return;
                }
                gw.busy = false;
                if (ex instanceof NetPermitException) {
                    schedulePermitRetry(gw);
                    return;
                }
                RaftNode server = gw.server;
                KvStatusResp resp = frame == null || ex != null ? null : frame.getBody();
                QueryStatusResp s = resp == null ? null : resp.raftServerStatus;
                if (ex != null) {
                    log.warn("query watch server failed, groupId={}, nodeId={}", gw.groupId, server.nodeId, ex);
                    if (RaftClient.isClientRpcError(ex)) {
                        return;
                    }
                    findWatchServerInLock(gw);
                    return;
                } else if (s == null || resp.watchCount < 0) {
                    log.warn("watch server unavailable, groupId={}, nodeId={}, watchCount={}",
                            gw.groupId, server.nodeId, resp == null ? null : resp.watchCount);
                    findWatchServerInLock(gw);
                    return;
                } else if (!s.isReadyForLocalRead()) {
                    // usually transient: replaying, installing snapshot, or the group is stopping
                    log.info("watch server not ready, groupId={}, nodeId={}, shouldStop={}, fatalError={}, finished={}, "
                                    + "installSnapshot={}, role={}, initFinished={}, initFailed={}, "
                                    + "lastApplyTimeToNowMillis={}, applyLagMillis={}",
                            gw.groupId, server.nodeId, s.isShouldStop(), s.isFatalError(), s.isFinished(),
                            s.isInstallSnapshot(), s.role, s.isInitFinished(), s.isInitFailed(),
                            s.lastApplyTimeToNowMillis, s.applyLagMillis);
                    findWatchServerInLock(gw);
                    return;
                } else {
                    groupInfoManager.refreshReadServer(gw.groupId, server);
                    gw.needCheckServer = false;
                    int expected = registeredWatchCount(gw);
                    if (resp.watchCount < expected) {
                        log.warn("watches lost, groupId={}, nodeId={}, expected={}, server={}",
                                gw.groupId, server.nodeId, expected, resp.watchCount);
                        gw.needSync = true;
                        gw.syncAll = true;
                    }
                }
                if (gw.needSync) {
                    syncGroupInLock(gw);
                }
            } catch (Throwable e) {
                log.error("check watch server failed, groupId={}", gw.groupId, e);
                gw.busy = false;
            } finally {
                lock.unlock();
            }
        }));
    }

    protected void sendQueryStatusReq(RaftNode n, int groupId, DtTime timeout, RpcCallback<KvStatusResp> rpcCallback) {
        PbIntWritePacket p = new PbIntWritePacket(Commands.DTKV_QUERY_STATUS, groupId);
        p.acquirePermitNoWait = true;
        DecoderCallbackCreator<KvStatusResp> d = ctx -> ctx.toDecoderCallback(new KvStatusResp());
        raftClient.getNioClient().sendRequest(n.peer, p, d, timeout, rpcCallback);
    }

    protected WritePacket processNotify(WatchNotifyReq req) {
        lock.lock();
        try {
            GroupWatches watch = watches.get(req.groupId);
            if (watch == null || groupInfoManager.getGroup(req.groupId) == null) {
                if (watch == null) {
                    log.warn("watch group not found, groupId={}, serverNodeId={}", req.groupId, req.nodeId);
                } else {
                    log.warn("group removed, groupId={}, serverNodeId={}", req.groupId, req.nodeId);
                    removeGroupWatches(watch);
                }
                EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.SUCCESS);
                p.bizCode = KvCodes.REMOVE_ALL_WATCH;
                return p;
            }
            if (req.notifyList == null || req.notifyList.isEmpty()) {
                return new EmptyBodyRespPacket(CmdCodes.SUCCESS);
            }
            // accept events first, then remove all watches on the old server (e.g. after server switch)
            RaftNode server = watch.server;
            boolean fromOldServer = server != null && server.nodeId != req.nodeId;
            int[] results = new int[req.notifyList.size()];
            int i = 0;
            for (WatchNotify n : req.notifyList) {
                ByteArray k = new ByteArray(n.key);
                KeyWatch w = watch.watches.get(k);
                if (w == null || w.needRemove || w.gw.removedFromMap) {
                    results[i] = KvCodes.REMOVE_WATCH;
                } else {
                    if (w.raftIndex < n.raftIndex) {
                        w.raftIndex = n.raftIndex;
                        WatchEvent e = new WatchEvent(watch.groupId, n.raftIndex, n.state, n.key, n.value);
                        addOrUpdateToNotifyQueue(w, e);
                    }
                    results[i] = KvCodes.SUCCESS;
                }
                i++;
            }
            fireListenerEventInLock();
            if (fromOldServer) {
                log.info("notify from old server, remove all watches on it, groupId={}, fromNodeId={}, currentServerNodeId={}",
                        req.groupId, req.nodeId, server.nodeId);
                EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.SUCCESS);
                p.bizCode = KvCodes.REMOVE_ALL_WATCH;
                return p;
            }
            WatchNotifyResp resp = new WatchNotifyResp(results);
            return new EncodableBodyWritePacket(resp);
        } finally {
            lock.unlock();
        }
    }

    private void fireListenerEventInLock() {
        if (stopped.get()) {
            return;
        }
        if (listener != null && !listenerTaskStart && notifyQueueHead != null) {
            listenerTaskStart = true;
            try {
                userExecutor.execute(this::runListenerTask);
            } catch (Throwable e) {
                log.error("", e);
                listenerTaskStart = false;
            }
        }
    }

    private void runListenerTask() {
        if (stopped.get()) {
            return;
        }
        KvListener listener;
        WatchEvent e = null;
        lock.lock();
        try {
            listener = this.listener;
            if (listener != null) {
                e = takeEventInLock();
            }
        } finally {
            lock.unlock();
        }
        try {
            if (e != null && groupInfoManager.getGroup(e.groupId) != null) {
                listener.onUpdate(e);
            }
        } catch (Throwable ex) {
            log.error("watch listener task failed", ex);
        }
        lock.lock();
        try {
            listenerTaskStart = false;
            fireListenerEventInLock();
        } finally {
            lock.unlock();
        }
    }

    private void addOrUpdateToNotifyQueue(KeyWatch w, WatchEvent e) {
        if (w.event != null) {
            w.event = e;
            return;
        }
        w.event = e;
        w.next = null;
        if (notifyQueueHead == null) {
            notifyQueueHead = w;
        } else {
            notifyQueueTail.next = w;
        }
        notifyQueueTail = w;
    }

    /**
     * manually take an event from notify queue.
     */
    public WatchEvent takeEvent() {
        lock.lock();
        try {
            return takeEventInLock();
        } finally {
            lock.unlock();
        }
    }

    private WatchEvent takeEventInLock() {
        KeyWatch w = notifyQueueHead;
        while (w != null && (w.event == null || w.gw.removedFromMap || w.needRemove
                || w.gw.watches.get(w.key) != w || groupInfoManager.getGroup(w.gw.groupId) == null)) {
            KeyWatch next = w.next;
            w.event = null;
            w.next = null;
            w = next;
        }
        if (w == null) {
            notifyQueueHead = null;
            notifyQueueTail = null;
            return null;
        }
        notifyQueueHead = w.next;
        w.next = null;
        if (notifyQueueHead == null) {
            notifyQueueTail = null;
        }
        WatchEvent e = w.event;
        w.event = null;
        return e;
    }

    /**
     * Set listener and user executor for watch events.
     * The listener callback will be executed in a globally serialized manner.
     * <p>
     * Note: Watch notifications provide eventual consistency guarantees. Multiple changes to the same key
     * may be coalesced into a single notification.
     */
    public void setListener(KvListener listener, Executor userExecutor) {
        Objects.requireNonNull(listener);
        Objects.requireNonNull(userExecutor);
        lock.lock();
        try {
            this.listener = listener;
            this.userExecutor = userExecutor;
            // Try to dispatch pending events immediately
            fireListenerEventInLock();
        } finally {
            lock.unlock();
        }
    }

    public void removeListener() {
        lock.lock();
        this.listener = null;
        this.userExecutor = null;
        lock.unlock();
    }

    /**
     * Remove all watches for all groups and notify servers to stop pushing.
     * If the client is stopping, only local cleanup is performed and the server is not notified.
     * This method should be called when client is closing to prevent further notifications.
     */
    public void removeAllWatch() {
        lock.lock();
        try {
            ArrayList<GroupWatches> list = new ArrayList<>(watches.values());
            for (GroupWatches gw : list) {
                if (stopped.get()) {
                    // syncGroupInLock returns early when stopped, remove directly
                    removeGroupWatches(gw);
                    continue;
                }
                // Mark all watches in this group for removal
                for (KeyWatch w : gw.watches.values()) {
                    w.needRemove = true;
                }
                gw.needSync = true;
                gw.syncAll = true; // Force full sync to ensure all watches are removed

                // Try to sync immediately to notify server
                syncGroupInLock(gw);
            }
        } finally {
            lock.unlock();
        }
    }

}
