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
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtThreadFactory;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetPermitException;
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
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * @author huangli
 */
public class RaftClient extends AbstractLifeCircle {
    private static final DtLog log = DtLogs.getLogger(RaftClient.class);
    private static volatile ExecutorService fallbackExecutor;
    private final RaftClientConfig config;
    protected final NioClient nioClient;
    // key is nodeId
    final ConcurrentHashMap<Integer, RaftNode> allNodes = new ConcurrentHashMap<>();
    // shared with GroupInfoManager, guards nodes and groups; never held across a blocking operation,
    // except inline callbacks and logging
    private final ReentrantLock lock = new ReentrantLock();
    // serializes clientAddNode() so the peers it adds are owned by one call and safe to roll back
    private final ReentrantLock addNodeLock = new ReentrantLock();
    final GroupInfoManager groupInfoManager;
    private final CopyOnWriteArrayList<ServerEventListener> serverEventListeners = new CopyOnWriteArrayList<>();

    public RaftClient() {
        this(new RaftClientConfig(), new NioClientConfig("RaftClient"));
    }

    public RaftClient(RaftClientConfig raftClientConfig, NioClientConfig nioClientConfig) {
        this.config = raftClientConfig;
        this.nioClient = new NioClient(nioClientConfig);
        this.groupInfoManager = new GroupInfoManager(this, nioClient, lock);
        // listeners may take locks, never run them in io thread (bizThreads may be 0)
        nioClient.register(Commands.RAFT_SERVER_EVENT_PUSH, new ServerEventProcessor(), this::executeInBizExecutor);
    }

    private void checkStatus() {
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
        // a leaderFuture callback runs under the raft lock, calling clientAddNode() there could deadlock with addNodeLock
        if (lock.isHeldByCurrentThread()) {
            throw new IllegalStateException("clientAddNode() must not be called inside raft client callbacks");
        }
        addNodeLock.lock();
        try {
            checkNodeConflict(nodes);
            ArrayList<RaftNode> added = addPeers(nodes);
            lock.lock();
            try {
                for (RaftNode n : added) {
                    allNodes.put(n.nodeId, n);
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
                }
            }
        } finally {
            lock.unlock();
        }
    }

    public void clientAddOrUpdateGroup(int groupId, int[] serverIds) throws NetException {
        requireNonNull(serverIds);
        DtUtil.checkPositive(groupId, "groupId");
        int len = serverIds.length;
        if (len == 0) {
            throw new IllegalArgumentException("servers is empty");
        }
        for (int i = 0; i < len; i++) {
            DtUtil.checkPositive(serverIds[i], "serverIds");
            for (int j = 0; j < len; j++) {
                if (i != j && serverIds[i] == serverIds[j]) {
                    throw new IllegalArgumentException("duplicated server id: " + serverIds[i]);
                }
            }
        }
        checkStatus();
        log.info("add or update group {}, serverIds={}", groupId, Arrays.toString(serverIds));
        groupInfoManager.addOrUpdateGroup(groupId, serverIds);
    }

    public void clientRemoveGroup(int groupId) throws NetException {
        checkStatus();
        groupInfoManager.removeGroup(groupId);
    }

    protected CompletableFuture<QueryStatusResp> queryRaftServerStatus(int nodeId, int groupId) {
        checkStatus();
        RaftNode n = getNode(nodeId);
        if (n == null) {
            return DtUtil.failedFuture(new RaftException("node not found: " + nodeId));
        }
        return queryRaftServerStatus(n, groupId, createDefaultTimeout());
    }

    public CompletableFuture<QueryStatusResp> queryRaftServerStatus(RaftNode n, int groupId, DtTime timeout) {
        PbIntWritePacket req = new PbIntWritePacket(Commands.RAFT_QUERY_STATUS, groupId);
        // never wait for a permit: some callers hold the raft lock or run on the biz executor
        req.acquirePermitNoWait = true;
        CompletableFuture<QueryStatusResp> f = new CompletableFuture<>();
        RpcCallback<QueryStatusResp> callback = RpcCallback.fromUnwrapFuture(f);
        nioClient.sendRequest(n.peer, req, QueryStatusResp.DECODER, timeout, callback);
        return f;
    }

    private static class SyncFutureCallback<T> implements RpcCallback<T> {

        private final CompletableFuture<ReadPacket<T>> future = new CompletableFuture<>();

        @Override
        public void call(ReadPacket<T> result, Throwable ex) {
            if (ex != null) {
                future.completeExceptionally(ex);
            } else {
                future.complete(result);
            }
        }
    }

    /**
     * Sync send request to raft leader of the group.
     * If current leader is unknown try to find leader first.
     * If receive NOT_RAFT_LEADER and with new leader info in extra, redirect the request to new leader.
     */
    public <T> ReadPacket<T> sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder, DtTime timeout) {
        SyncFutureCallback<T> c = new SyncFutureCallback<>();
        sendRequest(groupId, request, decoder, timeout, c);
        return waitFuture(c.future, timeout);
    }

    private <T> T waitFuture(CompletableFuture<T> f, DtTime timeout) {
        try {
            return f.get(timeout.getTimeout(TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            DtUtil.restoreInterruptStatus();
            DtUtil.tryReleaseAfterComplete(f);
            throw new NetException("interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = DtUtil.rootCause(e);
            if (cause instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            throw new NetException(e);
        } catch (TimeoutException e) {
            DtUtil.tryReleaseAfterComplete(f);
            throw new NetTimeoutException("timeout: " + timeout.getTimeout(TimeUnit.MILLISECONDS) + "ms", e);
        }
    }

    /**
     * Async send request to raft leader of the group.
     * If current leader is unknown try to find leader first.
     * If receive NOT_RAFT_LEADER and with new leader info in extra, redirect the request to new leader.
     */
    public <T> void sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                DtTime timeout, RpcCallback<T> callback) {
        checkStatus();
        GroupInfo groupInfo = groupInfoManager.getGroup(groupId);
        if (groupInfo == null) {
            invokeOriginCallback(callback, null, new NoSuchGroupException(groupId));
            return;
        }
        boolean getPermit = false;
        try {
            getPermit = nioClient.acquirePermit(request, timeout);
            if (groupInfo.leader != null && groupInfo.leader.peer.status == PeerStatus.connected
                    && (groupInfo.leaderFailTime == null ||
                    System.nanoTime() - groupInfo.leaderFailTime.createTimeNanos < 1_000_000_000)) {
                // one raft group has only one leader, if leader rpc fails, don't trigger findLeader at once,
                // the request still send to the current leader
                send(groupInfo, request, decoder, timeout, callback, 0, getPermit);
            } else {
                sendAfterUpdateLeader(groupId, request, decoder, 0, timeout, callback, groupInfo, getPermit);
            }
        } catch (Throwable e) {
            handleSendEx(request, callback, e, getPermit);
        }
    }

    private <T> void sendAfterUpdateLeader(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                           int retry, DtTime timeout, RpcCallback<T> callback, GroupInfo groupInfo,
                                           boolean getPermit) {
        CompletableFuture<GroupInfo> leaderFuture;
        if (groupInfo.leaderFuture == null) {
            leaderFuture = updateLeaderInfo(groupId, false);
        } else {
            leaderFuture = groupInfo.leaderFuture;
        }
        leaderFuture.whenComplete((gi, ex) -> {
            if (ex != null) {
                if (getPermit) {
                    nioClient.releasePermit(request);
                }
                invokeOriginCallback(callback, null, ex);
            } else if (timeout.isTimeout()) {
                if (getPermit) {
                    nioClient.releasePermit(request);
                }
                invokeOriginCallback(callback, null, new RaftTimeoutException(
                        "timeout after find leader for group " + groupId));
            } else {
                try {
                    send(gi, request, decoder, timeout, callback, retry, getPermit);
                } catch (Throwable e) {
                    handleSendEx(request, callback, e, getPermit);
                }
            }
        });
    }

    private <T> void handleSendEx(WritePacket request, RpcCallback<T> callback, Throwable e, boolean getPermit) {
        Throwable root = DtUtil.rootCause(e);
        if (e instanceof InterruptedException || root instanceof InterruptedException) {
            DtUtil.restoreInterruptStatus();
        }
        if (getPermit) {
            nioClient.releasePermit(request);
        }
        invokeOriginCallback(callback, null, e);
    }

    private <T> void send(GroupInfo groupInfo, WritePacket request, DecoderCallbackCreator<T> decoder,
                          DtTime timeout, RpcCallback<T> c, int retry, boolean getPermit) {
        RpcCallback<T> newCallback = (result, ex) -> wrapCallback(groupInfo, request, decoder, timeout, c,
                retry, getPermit, result, ex);
        sendRpcToPeer(groupInfo.leader.peer, request, decoder, timeout, newCallback);
    }

    protected <T> void sendRpcToPeer(Peer peer, WritePacket request, DecoderCallbackCreator<T> decoder,
                                     DtTime timeout, RpcCallback<T> callback) {
        nioClient.sendRequest(peer, request, decoder, timeout, callback);
    }

    private <T> void wrapCallback(GroupInfo groupInfo, WritePacket request, DecoderCallbackCreator<T> decoder,
                                  DtTime timeout, RpcCallback<T> c, int retry, boolean getPermit,
                                  ReadPacket<T> result, Throwable ex) {
        boolean shouldRelease = getPermit;
        boolean shouldInvokeCallback = true;
        try {
            if (ex instanceof NetCodeException) {
                NetCodeException ncEx = (NetCodeException) ex;
                switch (ncEx.getCode()) {
                    case CmdCodes.NOT_RAFT_LEADER: {
                        GroupInfo newGroupInfo = groupInfoManager.updateLeaderFromExtra(ncEx.getExtra(), groupInfo);
                        if (request.canRetry() && retry == 0) {
                            if (status == STATUS_RUNNING && newGroupInfo != null && newGroupInfo.leader != null
                                    && !timeout.isTimeout()) {
                                log.info("leader changed, update leader from node {} to {}, request will auto retry",
                                        groupInfo.leader.nodeId, newGroupInfo.leader.nodeId);
                                try {
                                    request.prepareRetry();
                                    send(newGroupInfo, request, decoder, timeout, c, 1, getPermit);
                                    // not release permit, it's released in the callback of send()
                                } catch (Throwable retryEx) {
                                    // release in handleSendEx
                                    handleSendEx(request, c, retryEx, getPermit);
                                }
                                shouldRelease = false;
                                shouldInvokeCallback = false;
                                return;
                            }
                        }
                        break;
                    }
                    case CmdCodes.NOT_INIT:
                    case CmdCodes.STOPPING:
                    case CmdCodes.RAFT_GROUP_NOT_INIT:
                    case CmdCodes.RAFT_GROUP_NOT_FOUND:
                    case CmdCodes.RAFT_GROUP_STOPPED: {
                        groupInfoManager.updateLeaderFailTime(groupInfo);
                        if (request.canRetry() && retry == 0 && status == STATUS_RUNNING) {
                            try {
                                request.prepareRetry();
                                // the groupInfo is not latest, it's ok here
                                sendAfterUpdateLeader(groupInfo.groupId, request, decoder, 1, timeout,
                                        c, groupInfo, getPermit);
                                // not release permit, it's released in the callback of send()
                            } catch (Throwable retryEx) {
                                // release in handleSendEx
                                handleSendEx(request, c, retryEx, getPermit);
                            }
                            shouldRelease = false;
                            shouldInvokeCallback = false;
                            return;
                        }
                        break;
                    }
                    case CmdCodes.SYS_ERROR:
                    case CmdCodes.FLOW_CONTROL:
                    case CmdCodes.RAFT_GROUP_ERROR:
                        groupInfoManager.updateLeaderFailTime(groupInfo);
                        break;
                    case CmdCodes.COMMAND_NOT_SUPPORT:
                    case CmdCodes.CLIENT_ERROR:
                    case CmdCodes.DECODE_ERROR:
                        break;
                    default:
                        log.error("unknown error code: {}", ncEx.getCode());
                        groupInfoManager.updateLeaderFailTime(groupInfo);
                }
            } else if (ex != null && !isClientRpcError(ex)) {
                groupInfoManager.updateLeaderFailTime(groupInfo);
            }
        } catch (Exception wrapperCallbackEx) {
            log.error("raft client callback error", wrapperCallbackEx);
            //noinspection ConstantValue
            if (ex != null && ex != wrapperCallbackEx) {
                ex.addSuppressed(wrapperCallbackEx);
            }
        } finally {
            if (shouldRelease) {
                nioClient.releasePermit(request);
            }
            if (shouldInvokeCallback) {
                invokeOriginCallback(c, result, ex);
            }
        }
    }

    private <T> void invokeOriginCallback(RpcCallback<T> c, ReadPacket<T> result, Throwable ex) {
        if (c != null) {
            boolean callInBizExecutor = config.useBizExecutor && nioClient.getBizExecutor() != null
                    && (!(c instanceof SyncFutureCallback));
            if (callInBizExecutor) {
                try {
                    nioClient.getBizExecutor().submit(() -> {
                        try {
                            c.call(result, ex);
                        } catch (Throwable callbackEx) {
                            log.error("RaftClient callback error", callbackEx);
                        }
                    });
                } catch (RejectedExecutionException rejectEx) {
                    log.error("callback task submit rejected");
                    try {
                        if (ex != null && ex != rejectEx) {
                            ex.addSuppressed(rejectEx);
                        }
                        c.call(result, ex);
                    } catch (Throwable callbackEx) {
                        log.error("RaftClient callback error", callbackEx);
                    }
                }
            } else {
                try {
                    c.call(result, ex);
                } catch (Throwable callbackEx) {
                    log.error("RaftClient callback error", callbackEx);
                }
            }
        }
    }

    /**
     * The future may complete in the io thread or inside the client lock, callbacks must not block;
     * clientAddNode() is rejected there.
     */
    public CompletableFuture<RaftNode> fetchLeader(int groupId) {
        checkStatus();
        return updateLeaderInfo(groupId, true).thenApply(gi -> gi.leader);
    }

    protected CompletableFuture<GroupInfo> updateLeaderInfo(Integer groupId, boolean force) {
        return groupInfoManager.updateLeaderInfo(groupId, force);
    }

    public GroupInfo getGroup(Integer groupId) {
        return groupInfoManager.getGroup(groupId);
    }

    public void refreshReadServer(int groupId, RaftNode node) {
        GroupInfo current = getGroup(groupId);
        if (current != null && node != null && current.readServer == node) {
            current.readServerRefreshMillis = System.currentTimeMillis();
        }
    }

    public void markReadServerFailed(GroupInfo group, RaftNode node) {
        groupInfoManager.markReadServerFailed(group, node);
    }

    public static boolean isClientRpcError(Throwable ex) {
        if (ex instanceof NetCodeException) {
            int code = ((NetCodeException) ex).getCode();
            return code == CmdCodes.CLIENT_ERROR || code == CmdCodes.DECODE_ERROR;
        }
        return ex instanceof NetPermitException || ex instanceof InterruptedException || ex instanceof TimeoutException;
    }

    /**
     * Probes for and caches a node ready for local reads.
     * The future returns null if the server list changes or no node is ready.
     */
    public CompletableFuture<RaftNode> findReadServer(GroupInfo group,
                                                      Function<RaftNode, CompletableFuture<QueryStatusResp>> query) {
        return findReadServer(group, null, query);
    }

    /** Records the failed node, if any, before selecting a read server. */
    public CompletableFuture<RaftNode> findReadServer(GroupInfo group, RaftNode failed,
                                                      Function<RaftNode, CompletableFuture<QueryStatusResp>> query) {
        CompletableFuture<RaftNode> result = new CompletableFuture<>();
        // Watch callers hold their own lock; take the raft lock only after dispatch.
        executeInBizExecutor(() -> {
            try {
                if (failed != null) {
                    groupInfoManager.markReadServerFailed(group, failed);
                }
                groupInfoManager.findReadServer(group, query, result);
            } catch (Throwable e) {
                log.error("find read server failed, groupId={}", group.groupId, e);
                result.completeExceptionally(e);
            }
        });
        return result;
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
        if (!serverEventListeners.isEmpty()) {
            executeInBizExecutor(() -> {
                for (ServerEventListener listener : serverEventListeners) {
                    try {
                        listener.onGroupChanged(groupId);
                    } catch (Throwable e) {
                        log.error("group change listener failed, groupId={}", groupId, e);
                    }
                }
            });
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
     * if there is no biz executor (bizThreads is 0) or it rejects the task (e.g. the client is stopping).
     * Tasks must be short and non-blocking.
     */
    public Future<?> submitInBizExecutor(Runnable task) {
        ExecutorService es = nioClient.getBizExecutor();
        if (es != null) {
            try {
                return es.submit(task);
            } catch (RejectedExecutionException e) {
                log.error("task submit rejected, run it in fallback executor", e);
            }
        }
        return getFallbackExecutor().submit(task);
    }

    /**
     * Same as {@link #submitInBizExecutor(Runnable)}, but without creating a Future.
     */
    public void executeInBizExecutor(Runnable task) {
        ExecutorService es = nioClient.getBizExecutor();
        if (es != null) {
            try {
                es.execute(task);
                return;
            } catch (RejectedExecutionException e) {
                log.error("task submit rejected, run it in fallback executor", e);
            }
        }
        getFallbackExecutor().execute(task);
    }

    private static ExecutorService getFallbackExecutor() {
        ExecutorService es = fallbackExecutor;
        if (es == null) {
            synchronized (RaftClient.class) {
                es = fallbackExecutor;
                if (es == null) {
                    es = Executors.newSingleThreadExecutor(new DtThreadFactory("DtClientFallbackExecutor", true));
                    fallbackExecutor = es;
                }
            }
        }
        return es;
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
            for (ServerEventListener listener : serverEventListeners) {
                try {
                    listener.onServerEvent(ev);
                } catch (Throwable e) {
                    log.error("server event listener error, groupId={}, nodeId={}, eventType={}",
                            ev.groupId, ev.nodeId, ev.eventType, e);
                }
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
