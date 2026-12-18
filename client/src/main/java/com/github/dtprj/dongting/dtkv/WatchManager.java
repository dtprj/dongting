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
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.ChannelListener;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.RaftServerEventPush;
import com.github.dtprj.dongting.raft.ServerEventListener;
import com.github.dtprj.dongting.raft.internal.GroupInfoManagerEx;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * @author huangli
 */
public class WatchManager implements ChannelListener, ServerEventListener {
    private static final DtLog log = DtLogs.getLogger(WatchManager.class);

    private final KvClient kvClient;
    private final RaftClient raftClient;
    private final NioClient nioClient;
    private final GroupInfoManagerEx groupInfoManager;
    private final long heartbeatIntervalMillis;
    private final long reRegisterJitterMillis;

    // Lock order: Watch -> Raft. Raft never notifies Watch under its lock.
    private final ReentrantLock lock = new ReentrantLock();
    private final HashMap<Integer, GroupWatches> watches = new HashMap<>();

    private KeyWatch notifyQueueHead;
    private KeyWatch notifyQueueTail;

    private final Runnable listenerTask = this::runListenerTask;
    private KvListener listener;
    private boolean listenerTaskRunning;

    private final class GroupWatches {
        final Integer groupId;
        final HashMap<ByteArray, KeyWatch> watches = new HashMap<>();
        GroupInfo group;
        RaftNode server;
        int generation;
        boolean busy;
        boolean needSync;
        boolean syncAll;
        boolean needCheckServer;
        boolean syncTaskQueued;

        boolean removedFromMap;
        ScheduledFuture<?> heartbeatFuture;

        GroupWatches(GroupInfo group) {
            this.groupId = group.groupId;
            this.group = group;
        }

        void scheduleSync() {
            if (needSync && !busy && !syncTaskQueued) {
                syncTaskQueued = nioClient.runInIoThread(() -> runSync(false));
            }
        }

        void scheduleHeartbeat() {
            heartbeatFuture = DtUtil.SCHEDULED_SERVICE.schedule(
                    () -> nioClient.runInIoThread(() -> runSync(true)),
                    heartbeatIntervalMillis, TimeUnit.MILLISECONDS);
        }

        private void runSync(boolean heartbeat) {
            lock.lock();
            try {
                if (heartbeat) {
                    needCheckServer = true;
                } else {
                    syncTaskQueued = false;
                }
                syncGroupInLock(this);
                if (heartbeat && !removedFromMap && !isStopped()) {
                    scheduleHeartbeat();
                }
            } finally {
                lock.unlock();
            }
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

    protected WatchManager(KvClient kvClient) {
        this.kvClient = kvClient;
        this.raftClient = kvClient.getRaftClient();
        this.nioClient = raftClient.getNioClient();
        this.groupInfoManager = (GroupInfoManagerEx) raftClient.getGroupInfoManager();
        this.heartbeatIntervalMillis = kvClient.config.watchHeartbeatMillis;
        this.reRegisterJitterMillis = kvClient.config.watchReRegisterJitterMillis;
    }

    void registerListeners() {
        groupInfoManager.addInternalServerEventListener(this);
        nioClient.getConfig().channelListeners.add(this);
    }

    void unregisterListeners() {
        groupInfoManager.removeInternalServerEventListener(this);
        // The channel listener list is not thread safe. A stopped listener is inert.
        if (nioClient.getStatus() == NioClient.STATUS_STOPPED) {
            nioClient.getConfig().channelListeners.remove(this);
        }
    }

    private boolean isStopped() {
        return kvClient.getStatus() >= KvClient.STATUS_PREPARE_STOP;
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
            if (isStopped()) {
                throw new IllegalStateException("KvClient is stopped");
            }
            GroupWatches gw = watches.get(groupId);
            GroupInfo group = requireGroup(groupId);
            int size = gw == null ? 0 : gw.watches.size();
            if (size + keys.length > WatchReq.MAX_SYNC_KEYS) {
                throw new IllegalArgumentException("too many watches: " + (size + keys.length));
            }
            if (gw == null) {
                gw = new GroupWatches(group);
                watches.put(gw.groupId, gw);
                gw.scheduleHeartbeat();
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
            gw.scheduleSync();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void onDisconnected(DtChannel dtc) {
        scheduleReRegister(dtc.getPeer(), 0);
    }

    @Override
    public void onServerEvent(RaftServerEventPush ev) {
        boolean serverStop = ev.eventType == RaftServerEventPush.EVENT_SERVER_STOP;
        if (!serverStop && (ev.eventType != RaftServerEventPush.EVENT_GROUP_STOP || ev.groupId <= 0)) {
            log.warn("ignore unknown server event, groupId={}, eventType={}, nodeId={}",
                    ev.groupId, ev.eventType, ev.nodeId);
            return;
        }
        RaftNode node = raftClient.getNode(ev.nodeId);
        if (node != null) {
            scheduleReRegister(node.peer, serverStop ? 0 : ev.groupId);
        }
    }

    private void scheduleReRegister(Peer peer, int groupId) {
        if (isStopped()) {
            return;
        }
        Runnable task = () -> reRegister(peer, groupId);
        long delay = reRegisterJitterMillis <= 0 ? 0 : ThreadLocalRandom.current().nextLong(reRegisterJitterMillis);
        if (delay == 0) {
            nioClient.runInIoThread(task);
        } else {
            DtUtil.SCHEDULED_SERVICE.schedule(() -> nioClient.runInIoThread(task), delay, TimeUnit.MILLISECONDS);
        }
    }

    private void reRegister(Peer peer, int groupId) {
        lock.lock();
        try {
            if (isStopped() || watches.isEmpty()) {
                return;
            }
            if (groupId == 0) {
                for (GroupWatches gw : new ArrayList<>(watches.values())) {
                    reRegisterInLock(gw, peer);
                }
            } else {
                reRegisterInLock(watches.get(groupId), peer);
            }
        } catch (Throwable e) {
            log.error("re-register watches failed", e);
        } finally {
            lock.unlock();
        }
    }

    private void reRegisterInLock(GroupWatches gw, Peer peer) {
        if (gw != null && gw.server != null && gw.server.peer == peer) {
            log.info("watch server disconnected or stopping, re-register watches, groupId={}, remote={}",
                    gw.groupId, peer.endPoint);
            findWatchServerInLock(gw);
        }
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

    // Re-attach watches left without a server when all members were unreachable.
    @Override
    public void onConnected(DtChannel dtc) {
        Peer peer = dtc.getPeer();
        lock.lock();
        try {
            if (isStopped()) {
                return;
            }
            for (GroupWatches gw : watches.values()) {
                if (gw.server == null && !gw.busy && gw.needSync && groupContainsPeer(gw.groupId, peer)) {
                    // Finish the handshake before selecting a new server.
                    gw.scheduleSync();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private boolean groupContainsPeer(Integer groupId, Peer peer) {
        GroupInfo gi = groupInfoManager.getGroup(groupId);
        if (gi != null) {
            for (int i = 0; i < gi.serverCount(); i++) {
                if (gi.serverAt(i).peer == peer) {
                    return true;
                }
            }
        }
        return false;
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
            gw.scheduleSync();
        } finally {
            lock.unlock();
        }
    }

    private void syncGroupInLock(GroupWatches gw) {
        try {
            if (isStopped()) {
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
            if (!gi.sameMembership(gw.group)) {
                // A retained member can keep serving across updates, but not across group removal.
                if (!gi.sameRegistration(gw.group) || gw.server == null || !gi.contains(gw.server)) {
                    gw.server = null;
                    gw.busy = false;
                }
                gw.group = gi;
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

    private boolean tryFinishRequestInLock(GroupWatches gw, int generation) {
        if (isStopped() || !gw.busy || gw.removedFromMap || generation != gw.generation) {
            return false;
        }
        // A response can arrive before the membership change notification.
        GroupInfo current = groupInfoManager.getGroup(gw.groupId);
        if (current == null || !current.sameMembership(gw.group)) {
            syncGroupInLock(gw);
            if (!gw.busy || generation != gw.generation) {
                return false;
            }
        }
        gw.busy = false;
        return true;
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
                if (!tryFinishRequestInLock(gw, generation)) {
                    return;
                }
                if (ex != null) {
                    log.warn("sync watches failed, groupId={}, remote={}, ex={}",
                            gw.groupId, server.peer.endPoint, ex.toString());
                    if (RaftClient.isClientRpcError(ex)) {
                        gw.needSync = true;
                        gw.syncAll = true;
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
        sendSyncReq(server, req, c);
    }

    protected void sendSyncReq(RaftNode n, WatchReq req, RpcCallback<Void> c) {
        EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTKV_SYNC_WATCH, req);
        groupInfoManager.sendControlRequest(n, packet,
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
        if (gw.heartbeatFuture != null) {
            gw.heartbeatFuture.cancel(false);
            gw.heartbeatFuture = null;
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
                groupInfoManager.markReadServerFailed(gi, failed);
            }
            return;
        }
        int generation = ++gw.generation;
        gw.busy = true;
        gw.needSync = true;
        gw.syncAll = true;
        if (failed == null) {
            GroupInfo current = groupInfoManager.getGroup(gw.groupId);
            if (current != null && current.sameMembership(gi)) {
                gw.server = groupInfoManager.getCachedReadServer(current);
            }
            if (gw.server != null) {
                gw.busy = false;
                gw.needCheckServer = false;
                syncGroupInLock(gw);
                return;
            }
        }
        groupInfoManager.findReadServer(gi, failed, null, (selected, ex) ->
                onWatchServerFound(gw, generation, selected, ex));
    }

    private void onWatchServerFound(GroupWatches gw, int generation, GroupInfo selected, Throwable ex) {
        lock.lock();
        try {
            if (!tryFinishRequestInLock(gw, generation)) {
                return;
            }
            if (ex != null) {
                log.warn("no read server found for group {}: {}", gw.groupId, ex.toString());
            } else {
                gw.server = selected.readServer;
                gw.needCheckServer = false;
                syncGroupInLock(gw);
            }
        } catch (Throwable e) {
            log.error("find watch server failed, groupId={}", gw.groupId, e);
            gw.busy = false;
        } finally {
            lock.unlock();
        }
    }

    private void checkWatchStatus(GroupWatches gw) {
        int generation = gw.generation;
        sendQueryStatusReq(gw.server, gw.groupId, (frame, ex) -> {
            lock.lock();
            try {
                if (!tryFinishRequestInLock(gw, generation)) {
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
                    groupInfoManager.refreshReadServer(gw.group, server);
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
        });
    }

    protected void sendQueryStatusReq(RaftNode n, int groupId, RpcCallback<KvStatusResp> rpcCallback) {
        PbIntWritePacket p = new PbIntWritePacket(Commands.DTKV_QUERY_STATUS, groupId);
        DecoderCallbackCreator<KvStatusResp> d = ctx -> ctx.toDecoderCallback(new KvStatusResp());
        groupInfoManager.sendControlRequest(n, p, d, raftClient.createDefaultTimeout(), rpcCallback);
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
        if (listener != null && !listenerTaskRunning && notifyQueueHead != null && !isStopped()) {
            listenerTaskRunning = true;
            raftClient.executeInBizExecutor(listenerTask);
        }
    }

    private void runListenerTask() {
        KvListener listener;
        WatchEvent e;
        lock.lock();
        try {
            listener = this.listener;
            e = listener != null && !isStopped() ? takeEventInLock() : null;
            if (e == null) {
                listenerTaskRunning = false;
                return;
            }
        } finally {
            lock.unlock();
        }
        try {
            if (groupInfoManager.getGroup(e.groupId) != null) {
                listener.onUpdate(e);
            }
        } catch (Throwable ex) {
            log.error("watch listener task failed", ex);
        }
        lock.lock();
        try {
            listenerTaskRunning = false;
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
     * Deliver watch events serially across all groups on the client's biz executor.
     * Multiple changes to the same key may be coalesced into a single notification.
     */
    public void setListener(KvListener listener) {
        Objects.requireNonNull(listener);
        lock.lock();
        try {
            this.listener = listener;
            fireListenerEventInLock();
        } finally {
            lock.unlock();
        }
    }

    public void removeListener() {
        lock.lock();
        this.listener = null;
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
            if (isStopped()) {
                for (GroupWatches gw : new ArrayList<>(watches.values())) {
                    removeGroupWatches(gw);
                }
                return;
            }
            for (GroupWatches gw : watches.values()) {
                for (KeyWatch w : gw.watches.values()) {
                    w.needRemove = true;
                }
                gw.needSync = true;
                gw.syncAll = true;
                gw.scheduleSync();
            }
        } finally {
            lock.unlock();
        }
    }

}
