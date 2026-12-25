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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtThreadFactory;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.PacketType;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.ReqProcessor;
import com.github.dtprj.dongting.net.RpcBodyFuture;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.RpcFuture;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl.LeaderFuture;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

import static java.util.Objects.requireNonNull;

/**
 * Routing and connections for KvClient and MqClient, not a standalone application client.
 * A shared instance supports at most one client of each type, even for disjoint groups.
 * Construct both clients before starting RaftClient, then start them. Stop them before RaftClient.
 * Neither client starts or stops a shared instance.
 * Never make synchronous RPCs on the IO thread: they can deadlock, and we deliberately omit the thread check.
 * Synchronous RPCs wait for the last attempt to finish before reporting a timeout or interruption.
 *
 * @author huangli
 */
public class RaftClient extends AbstractLifeCircle {
    private static final DtLog log = DtLogs.getLogger(RaftClient.class);
    private final RaftClientConfig config;
    protected final NioClient nioClient;
    // key is nodeId
    final ConcurrentHashMap<Integer, RaftNode> allNodes = new ConcurrentHashMap<>();
    // Shared with GroupInfoManager. Never wait or invoke user callbacks under this lock.
    private final ReentrantLock lock = new ReentrantLock();
    // serializes clientAddNode() so the peers it adds are owned by one call and safe to roll back
    private final ReentrantLock addNodeLock = new ReentrantLock();
    final GroupInfoManagerImpl groupInfoManager;
    // Always defer: the caller may still hold the raft lock.
    final Executor ioExecutor;
    protected final Executor bizExecutor = this::executeInBizExecutor;
    final CopyOnWriteArrayList<ServerEventListener> internalServerEventListeners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<ServerEventListener> serverEventListeners = new CopyOnWriteArrayList<>();

    public RaftClient() {
        this(new RaftClientConfig(), new NioClientConfig("RaftClient"));
    }

    public RaftClient(RaftClientConfig raftClientConfig, NioClientConfig nioClientConfig) {
        this.config = raftClientConfig;
        DtUtil.checkPositive(config.probeTimeoutMillis, "probeTimeoutMillis");
        this.nioClient = new NioClient(nioClientConfig);
        this.ioExecutor = task -> {
            if (!nioClient.runInIoThread(task)) {
                // The worker may still be draining previously accepted tasks.
                Fallback.IO.execute(task);
            }
        };
        this.groupInfoManager = new GroupInfoManagerImpl(this, nioClient, lock);
        nioClient.register(Commands.RAFT_SERVER_EVENT_PUSH, new ServerEventProcessor(), null);
    }

    void checkStatus() {
        if (status != AbstractLifeCircle.STATUS_RUNNING) {
            throw new IllegalStateException("RaftClient is not running");
        }
    }

    public void clientAddNode(String servers) {
        List<RaftNode> list = RaftNode.parseServers(servers);
        clientAddNode(list);
    }

    public void clientAddNode(List<RaftNode> nodes) {
        requireNonNull(nodes);
        nodes.forEach(n -> DtUtil.checkPositive(n.nodeId, "nodeId"));
        if (nodes.stream().map(n -> n.nodeId).distinct().count() != nodes.size()) {
            throw new IllegalArgumentException("duplicated node id");
        }
        if (nodes.stream().map(n -> n.hostPort).distinct().count() != nodes.size()) {
            throw new IllegalArgumentException("duplicated host port");
        }
        checkStatus();
        // Always acquire addNodeLock before the raft lock.
        if (lock.isHeldByCurrentThread()) {
            throw new IllegalStateException("clientAddNode() must not be called with the raft lock held");
        }
        addNodeLock.lock();
        try {
            checkNodeConflict(nodes);
            ArrayList<RaftNode> added = addPeers(nodes);
            lock.lock();
            try {
                for (RaftNode n : added) {
                    allNodes.put(n.nodeId, n);
                    log.info("add node, nodeId={}, endpoint={}", n.nodeId, n.hostPort);
                }
            } finally {
                lock.unlock();
            }
        } finally {
            addNodeLock.unlock();
        }
    }

    private void checkNodeConflict(List<RaftNode> nodes) {
        lock.lock();
        try {
            HashSet<HostPort> existingHostPorts = new HashSet<>(allNodes.size() << 1);
            for (RaftNode n : allNodes.values()) {
                existingHostPorts.add(n.hostPort);
            }
            for (RaftNode newNode : nodes) {
                if (allNodes.get(newNode.nodeId) != null) {
                    throw new RaftException("node " + newNode.nodeId + " already exists");
                }
                if (existingHostPorts.contains(newNode.hostPort)) {
                    throw new RaftException("node " + newNode.hostPort + " already exists");
                }
            }
        } finally {
            lock.unlock();
        }
    }

    // the io worker completes these futures, so wait without the raft lock
    private ArrayList<RaftNode> addPeers(List<RaftNode> nodes) {
        ArrayList<CompletableFuture<RaftNode>> futures = new ArrayList<>(nodes.size());
        for (RaftNode n : nodes) {
            // this operation should finish quickly
            CompletableFuture<Peer> f = nioClient.addPeer(n.hostPort);
            futures.add(f.thenApply(peer -> new RaftNode(n.nodeId, n.hostPort, peer)));
        }
        ArrayList<RaftNode> added = new ArrayList<>(nodes.size());
        boolean success = false;
        try {
            DtTime timeout = new DtTime(10, TimeUnit.SECONDS);
            for (CompletableFuture<RaftNode> f : futures) {
                long rest = timeout.rest(TimeUnit.MILLISECONDS);
                if (rest <= 0) {
                    throw new TimeoutException();
                }
                added.add(f.get(rest, TimeUnit.MILLISECONDS));
            }
            success = true;
            return added;
        } catch (InterruptedException e) {
            DtUtil.restoreInterruptStatus();
            throw new NetException(e);
        } catch (Exception e) {
            throw new NetException(e);
        } finally {
            if (!success) {
                // all success or all fail
                for (RaftNode n : nodes) {
                    nioClient.removePeer(n.hostPort);
                }
            }
        }
    }

    public void clientRemoveNode(int... nodeIds) {
        checkStatus();
        lock.lock();
        try {
            for (int id : nodeIds) {
                if (groupInfoManager.isNodeInUseInLock(id)) {
                    throw new RaftException("node " + id + " is in use");
                }
            }
            for (int id : nodeIds) {
                RaftNode n = allNodes.remove(id);
                if (n != null) {
                    nioClient.removePeer(n.hostPort);
                    log.info("remove node, nodeId={}, endpoint={}", n.nodeId, n.hostPort);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    public final GroupInfoManager getGroupInfoManager() {
        return groupInfoManager;
    }

    protected CompletableFuture<QueryStatusResp> queryRaftServerStatus(int nodeId, int groupId) {
        checkStatus();
        RaftNode n = getNode(nodeId);
        if (n == null) {
            return failedUserFuture(new RaftException("node not found: " + nodeId));
        }
        return queryRaftServerStatus(n, groupId, createDefaultTimeout());
    }

    /** Delivers the query result on the biz executor. */
    public CompletableFuture<QueryStatusResp> queryRaftServerStatus(RaftNode n, int groupId, DtTime timeout) {
        RpcBodyFuture<QueryStatusResp> result = new RpcBodyFuture<>(bizExecutor);
        queryRaftServerStatus(n, groupId, timeout, result);
        return result;
    }

    void queryRaftServerStatus(RaftNode n, int groupId, DtTime timeout, RpcCallback<QueryStatusResp> callback) {
        try {
            sendStatusQuery(n, groupId, timeout, callback);
        } catch (Exception e) {
            callback.call(null, e);
        }
    }

    protected void sendStatusQuery(RaftNode n, int groupId, DtTime timeout, RpcCallback<QueryStatusResp> callback) {
        PbIntWritePacket req = new PbIntWritePacket(Commands.RAFT_QUERY_STATUS, groupId);
        groupInfoManager.sendControlRequest(n, req, QueryStatusResp.DECODER, timeout, callback);
    }

    /**
     * Sync send request to raft leader of the group.
     * If current leader is unknown try to find leader first.
     * On NOT_RAFT_LEADER, retry at most once and only if the server confirms rejection before append
     * and identifies a new leader. Without that confirmation the write may still commit.
     */
    public <T> ReadPacket<T> sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder, DtTime timeout) {
        RpcFuture<T> f = new RpcFuture<>();
        sendRequest(groupId, request, decoder, timeout, f, false);
        return waitFuture(f, timeout, false);
    }

    private <T> T waitFuture(CompletableFuture<T> f, DtTime timeout, boolean unwrapTimeout) {
        // Wait for RPC completion even past the deadline so no send or retry can still read the caller's input.
        try {
            return f.get(timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            DtUtil.waitAndRelease(f);
            DtUtil.restoreInterruptStatus();
            throw new NetException("interrupted", e);
        } catch (ExecutionException e) {
            if (unwrapTimeout && e.getCause() instanceof NetTimeoutException) {
                throw (NetTimeoutException) e.getCause();
            }
            Throwable cause = DtUtil.rootCause(e);
            if (cause instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            throw new NetException(e);
        } catch (TimeoutException e) {
            DtUtil.waitAndRelease(f);
            throw new NetTimeoutException("timeout: " + timeout.getTimeout(TimeUnit.MILLISECONDS) + "ms", e);
        }
    }

    /**
     * Async send request to raft leader of the group.
     * If current leader is unknown try to find leader first.
     * On NOT_RAFT_LEADER, retry at most once and only if the server confirms rejection before append
     * and identifies a new leader. Without that confirmation the write may still commit.
     * Callback dispatch follows {@link RaftClientConfig#useBizExecutor}.
     */
    public <T> void sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                DtTime timeout, RpcCallback<T> callback) {
        sendRequest(groupId, request, decoder, timeout, callback, config.useBizExecutor);
    }

    <T> void sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                         DtTime timeout, RpcCallback<T> callback, boolean callbackInBiz) {
        checkStatus();
        new RaftRequest<>(request, decoder, timeout, callback, callbackInBiz).start(groupId);
    }

    /** Read from a replica, which may return stale data. */
    public <T extends ReadServerResp> T sendReplicaReadRequest(Integer groupId, int command, Encodable body,
                                                              DecoderCallbackCreator<T> decoder, DtTime timeout) {
        checkStatus();
        CallbackFuture<T> f = new CallbackFuture<>();
        new ReadRequest<>(this, command, body, decoder, timeout, f, false).start(groupId);
        return waitFuture(f, timeout, true);
    }

    /** Async replica read; data may be stale. Callback dispatch follows {@link RaftClientConfig#useBizExecutor}. */
    public <T extends ReadServerResp> void sendReplicaReadRequest(Integer groupId, int command, Encodable body,
                                                                 DecoderCallbackCreator<T> decoder, DtTime timeout,
                                                                 FutureCallback<T> callback) {
        checkStatus();
        new ReadRequest<>(this, command, body, decoder, timeout, callback, config.useBizExecutor).start(groupId);
    }

    /**
     * For internal use only. Always dispatches the callback via {@link #executeInBizExecutor(Runnable)},
     * regardless of {@link RaftClientConfig#useBizExecutor}.
     */
    protected <T> void sendRequestWithBizCallback(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                                  DtTime timeout, RpcCallback<T> callback) {
        sendRequest(groupId, request, decoder, timeout, callback, true);
    }

    protected <T> void sendRpcToPeer(Peer peer, WritePacket request, DecoderCallbackCreator<T> decoder,
                                     DtTime timeout, RpcCallback<T> callback) {
        nioClient.sendRequest(peer, request, decoder, timeout, callback);
    }

    // One callback owns the business request's permit across leader lookup and retry.
    private final class RaftRequest<T> implements RpcCallback<T>, Runnable {
        private WritePacket request;
        private DecoderCallbackCreator<T> decoder;
        private final DtTime timeout;
        private final RpcCallback<T> callback;
        private final boolean callbackInBiz;
        private ReadPacket<T> callbackResult;
        private Throwable callbackEx;
        private boolean ownsPermit;
        private GroupInfo group;
        private boolean afterLookup;
        private boolean retried;

        RaftRequest(WritePacket request, DecoderCallbackCreator<T> decoder, DtTime timeout,
                    RpcCallback<T> callback, boolean callbackInBiz) {
            this.request = requireNonNull(request);
            this.decoder = decoder;
            this.timeout = timeout;
            this.callback = callback;
            this.callbackInBiz = callbackInBiz;
        }

        void start(Integer groupId) {
            try {
                ownsPermit = nioClient.acquirePermit(request, timeout);
                GroupInfo current = groupInfoManager.getGroup(groupId);
                if (current == null) {
                    throw new NoSuchGroupException(groupId);
                }
                sendOrLookup(current);
            } catch (Throwable e) {
                handleSendEx(e);
            }
        }

        private void sendOrLookup(GroupInfo current) {
            if (current.canSendToLeader()) {
                send(current);
            } else {
                lookupLeader(current);
            }
        }

        private void lookupLeader(GroupInfo current) {
            afterLookup = true;
            CompletableFuture<GroupInfo> leaderFuture = groupInfoManager.updateLeaderInfo(current, false);
            awaitLookup(leaderFuture, timeout, current.groupId, true, this::onLeaderFound);
        }

        private void onLeaderFound(GroupInfo selected, Throwable ex) {
            if (ex != null) {
                failBeforeSend(ex);
                return;
            }
            try {
                GroupInfo current = groupInfoManager.currentGroup(selected);
                if (current == null) {
                    throw new NoSuchGroupException(selected.groupId);
                }
                if (timeout.isTimeout()) {
                    throw new RaftTimeoutException("timeout after find leader for group " + selected.groupId);
                }
                if (current.leader != selected.leader && log.isDebugEnabled()) {
                    log.debug("leader changed before send, groupId={}, selected={}, current={}",
                            selected.groupId, selected.leader, current.leader);
                }
                sendOrLookup(current);
            } catch (Throwable e) {
                handleSendEx(e);
            }
        }

        private void send(GroupInfo target) {
            group = target;
            sendRpcToPeer(target.leader.peer, request, decoder, timeout, this);
        }

        private void handleSendEx(Throwable e) {
            if (e instanceof InterruptedException || DtUtil.rootCause(e) instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            failBeforeSend(e);
        }

        private void failBeforeSend(Throwable e) {
            request.clean();
            finish(null, e);
        }

        private void finish(ReadPacket<T> result, Throwable ex) {
            if (ownsPermit) {
                nioClient.releasePermit(request);
            }
            if (callbackInBiz && callback != null) {
                // Don't retain request data while the callback is queued.
                request = null;
                decoder = null;
                group = null;
                callbackResult = result;
                callbackEx = ex;
                executeInBizExecutor(this);
            } else {
                FutureCallback.callResult(callback, result, ex);
            }
        }

        @Override
        public void run() {
            ReadPacket<T> result = callbackResult;
            Throwable ex = callbackEx;
            callbackResult = null;
            callbackEx = null;
            FutureCallback.callResult(callback, result, ex);
        }

        @Override
        public void call(ReadPacket<T> result, Throwable ex) {
            if (ex != null) {
                try {
                    if (ex instanceof NetCodeException) {
                        if (handleCodeAndRetry((NetCodeException) ex)) {
                            return;
                        }
                    } else if (shouldMarkServerFailed(ex, afterLookup || retried)) {
                        groupInfoManager.updateFirstLeaderFailTime(group);
                    }
                } catch (Throwable e) {
                    log.error("raft client callback error", e);
                    if (ex != e) {
                        ex.addSuppressed(e);
                    }
                }
            }
            finish(result, ex);
        }

        private boolean handleCodeAndRetry(NetCodeException ex) {
            switch (ex.getCode()) {
                case CmdCodes.NOT_RAFT_LEADER:
                    GroupInfo retryTarget = groupInfoManager.updateLeaderFromExtra(ex.getExtra(), group);
                    if (retryTarget != null && canRetry()) {
                        retry(retryTarget, retryTarget.leader.peer.status == PeerStatus.connected);
                        return true;
                    }
                    break;
                case CmdCodes.NOT_INIT:
                case CmdCodes.STOPPING:
                case CmdCodes.RAFT_GROUP_NOT_INIT:
                case CmdCodes.RAFT_GROUP_NOT_FOUND:
                    groupInfoManager.updateFirstLeaderFailTime(group);
                    if (canRetry()) {
                        retry(group, false);
                        return true;
                    }
                    break;
                case CmdCodes.RAFT_GROUP_STOPPED:
                    groupInfoManager.updateFirstLeaderFailTime(group);
                    if (canRetry() && isRetryableGroupStop(ex.getExtra())) {
                        retry(group, false);
                        return true;
                    }
                    break;
                case CmdCodes.SYS_ERROR:
                case CmdCodes.FLOW_CONTROL:
                case CmdCodes.RAFT_GROUP_ERROR:
                    groupInfoManager.updateFirstLeaderFailTime(group);
                    break;
                case CmdCodes.COMMAND_NOT_SUPPORT:
                case CmdCodes.CLIENT_ERROR:
                case CmdCodes.DECODE_ERROR:
                    break;
                default:
                    log.error("unknown error code: {}", ex.getCode());
                    groupInfoManager.updateFirstLeaderFailTime(group);
            }
            return false;
        }

        private boolean canRetry() {
            return !retried && status == STATUS_RUNNING && request.canRetry() && !timeout.isTimeout();
        }

        private boolean isRetryableGroupStop(byte[] extra) {
            return Boolean.parseBoolean(RaftExtra.parse(extra).get(RaftExtra.RETRYABLE));
        }

        private void retry(GroupInfo target, boolean direct) {
            retried = true;
            request.prepareRetry();
            try {
                if (direct) {
                    send(target);
                } else {
                    lookupLeader(target);
                }
            } catch (Throwable e) {
                handleSendEx(e);
            }
        }
    }

    public static boolean isClientRpcError(Throwable ex) {
        if (ex instanceof NetCodeException) {
            int code = ((NetCodeException) ex).getCode();
            return code == CmdCodes.CLIENT_ERROR || code == CmdCodes.DECODE_ERROR;
        }
        return ex instanceof InterruptedException || ex instanceof TimeoutException
                || ex instanceof NetException && ((NetException) ex).isLocal();
    }

    static boolean shouldMarkServerFailed(Throwable ex, boolean afterLookup) {
        // The remaining business RPC deadline after lookup or redirection says little about this node.
        return !isClientRpcError(ex) && !(afterLookup && ex instanceof NetTimeoutException);
    }

    public DtTime createProbeTimeout() {
        return new DtTime(Math.min(config.rpcTimeoutMillis, config.probeTimeoutMillis), TimeUnit.MILLISECONDS);
    }

    protected <T> CompletableFuture<T> failedUserFuture(Throwable ex) {
        CallbackFuture<T> result = new CallbackFuture<>(bizExecutor);
        result.call(null, ex);
        return result;
    }

    <T> CompletableFuture<T> toUserFuture(CompletableFuture<T> shared) {
        CallbackFuture<T> result = new CallbackFuture<>(bizExecutor);
        shared.whenComplete(result);
        return result;
    }

    void awaitLookup(CompletableFuture<GroupInfo> lookup, DtTime callerDeadline, int groupId,
                     boolean findLeader, BiConsumer<GroupInfo, Throwable> callback) {
        if (callerDeadline != null && callerDeadline.isTimeout()) {
            ioExecutor.execute(() -> callback.accept(null, lookupTimeout(groupId, findLeader)));
            return;
        }
        if (lookup.isDone()) {
            // Never re-enter the registering caller, even on the IO thread.
            lookup.whenCompleteAsync(callback, ioExecutor);
            return;
        }
        if (callerDeadline == null) {
            onLookupComplete(lookup, callback);
            return;
        }
        DtTime probeDeadline = createProbeTimeout();
        DtTime deadline = probeDeadline.compareTo(callerDeadline) < 0 ? probeDeadline : callerDeadline;
        // The timeout may already be queued on IO when the lookup cancels the timer.
        AtomicReference<BiConsumer<GroupInfo, Throwable>> pending = new AtomicReference<>(callback);
        ScheduledFuture<?> timer = DtUtil.SCHEDULED_SERVICE.schedule(() -> ioExecutor.execute(() -> {
            BiConsumer<GroupInfo, Throwable> cb = pending.getAndSet(null);
            if (cb != null) {
                cb.accept(null, lookupTimeout(groupId, findLeader));
            }
        }), deadline.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
        onLookupComplete(lookup, (group, ex) -> {
            timer.cancel(false);
            BiConsumer<GroupInfo, Throwable> cb = pending.getAndSet(null);
            if (cb == null) {
                return;
            }
            if (deadline.isTimeout()) {
                cb.accept(null, lookupTimeout(groupId, findLeader));
            } else {
                cb.accept(group, ex);
            }
        });
    }

    private void onLookupComplete(CompletableFuture<GroupInfo> lookup, BiConsumer<GroupInfo, Throwable> callback) {
        if (lookup instanceof LeaderFuture) {
            LeaderFuture leaderFuture = (LeaderFuture) lookup;
            if (leaderFuture.tryAddWaiter(callback)) {
                return;
            }
        }
        // Also used by read lookups and leader lookups completed after the isDone() check.
        lookup.whenComplete((group, ex) -> {
            if (nioClient.isIoThread()) {
                callback.accept(group, ex);
            } else {
                ioExecutor.execute(() -> callback.accept(group, ex));
            }
        });
    }

    private static RuntimeException lookupTimeout(int groupId, boolean findLeader) {
        return findLeader ? new RaftTimeoutException("timeout finding leader for group " + groupId)
                : new NetTimeoutException("timeout selecting read replica for group " + groupId);
    }

    public RaftNode getNode(Integer nodeId) {
        return allNodes.get(nodeId);
    }

    public boolean addServerEventListener(ServerEventListener listener) {
        requireNonNull(listener);
        return serverEventListeners.addIfAbsent(listener);
    }

    public boolean removeServerEventListener(ServerEventListener listener) {
        requireNonNull(listener);
        return serverEventListeners.remove(listener);
    }

    void fireGroupChanged(int groupId) {
        if (!internalServerEventListeners.isEmpty()) {
            ioExecutor.execute(() -> notifyGroupChanged(internalServerEventListeners, groupId));
        }
        if (!serverEventListeners.isEmpty()) {
            executeInBizExecutor(() -> notifyGroupChanged(serverEventListeners, groupId));
        }
    }

    private static void notifyGroupChanged(List<ServerEventListener> listeners, int groupId) {
        for (ServerEventListener listener : listeners) {
            try {
                listener.onGroupChanged(groupId);
            } catch (Throwable e) {
                log.error("group change listener failed, groupId={}", groupId, e);
            }
        }
    }

    private static void notifyServerEvent(List<ServerEventListener> listeners, RaftServerEventPush ev) {
        for (ServerEventListener listener : listeners) {
            try {
                listener.onServerEvent(ev);
            } catch (Throwable e) {
                log.error("server event listener error, groupId={}, nodeId={}, eventType={}",
                        ev.groupId, ev.nodeId, ev.eventType, e);
            }
        }
    }

    @Override
    protected void doStart() {
        nioClient.start();
    }

    @Override
    protected void doStop(DtTime timeout, boolean force) {
        nioClient.stop(timeout);
    }

    public NioClient getNioClient() {
        return nioClient;
    }

    /**
     * Submit a task to the biz executor of NioClient, or to the shared single-thread fallback executor
     * if the biz executor has not started or rejects the task (e.g. the client is stopping).
     */
    public void executeInBizExecutor(Runnable task) {
        ExecutorService es = nioClient.getBizExecutor();
        if (es != null) {
            try {
                es.execute(task);
                return;
            } catch (RejectedExecutionException e) {
                log.debug("biz executor rejected task, using fallback executor");
            }
        }
        Fallback.BIZ.execute(task);
    }

    // Shutdown cleanup must never queue behind a blocking user callback.
    private static final class Fallback {
        static final Executor IO = Executors.newSingleThreadExecutor(new DtThreadFactory("DtClientIoFallback", true));
        static final Executor BIZ = Executors.newSingleThreadExecutor(new DtThreadFactory("DtClientFallbackExecutor", true));
    }

    public DtTime createDefaultTimeout() {
        return new DtTime(config.rpcTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    public RaftClientConfig getConfig() {
        return config;
    }

    private class ServerEventProcessor extends ReqProcessor<RaftServerEventPush> {

        @Override
        public DecoderCallback<RaftServerEventPush> createDecoderCallback(int command, DecodeContext context) {
            return context.toDecoderCallback(new RaftServerEventPush.Callback());
        }

        @Override
        public WritePacket process(ReadPacket<RaftServerEventPush> packet, ReqContext reqContext) {
            // nioClient stops last, pushes may still arrive while stopping
            if (status >= STATUS_PREPARE_STOP) {
                return packet.packetType == PacketType.TYPE_ONE_WAY ? null : new EmptyBodyRespPacket(CmdCodes.STOPPING);
            }
            RaftServerEventPush ev = packet.getBody();
            notifyServerEvent(internalServerEventListeners, ev);
            if (!serverEventListeners.isEmpty()) {
                executeInBizExecutor(() -> notifyServerEvent(serverEventListeners, ev));
            }
            if (packet.packetType == PacketType.TYPE_ONE_WAY) {
                return null;
            } else {
                // currently, server event push is always one-way,
                // but we keep the code in case it changes in the future
                return new EmptyBodyRespPacket(CmdCodes.SUCCESS);
            }
        }
    }
}
