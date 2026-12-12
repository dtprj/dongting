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
package com.github.dtprj.dongting.raft.server;

import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.fiber.Dispatcher;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.ChannelListener;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.NioConfig;
import com.github.dtprj.dongting.net.NioNet;
import com.github.dtprj.dongting.net.NioServer;
import com.github.dtprj.dongting.net.NioServerConfig;
import com.github.dtprj.dongting.net.SimpleWritePacket;
import com.github.dtprj.dongting.perf.DefaultRpcPerf;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.RaftServerEventPush;
import com.github.dtprj.dongting.raft.impl.ApplyManager;
import com.github.dtprj.dongting.raft.impl.CommitManager;
import com.github.dtprj.dongting.raft.impl.DecodeContextEx;
import com.github.dtprj.dongting.raft.impl.GroupComponents;
import com.github.dtprj.dongting.raft.impl.InitFiberFrame;
import com.github.dtprj.dongting.raft.impl.LinearTaskRunner;
import com.github.dtprj.dongting.raft.impl.MemberManager;
import com.github.dtprj.dongting.raft.impl.NodeManager;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftShareStatus;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.impl.ReplicateManager;
import com.github.dtprj.dongting.raft.impl.ShutdownFiberFrame;
import com.github.dtprj.dongting.raft.impl.TailCache;
import com.github.dtprj.dongting.raft.impl.VoteManager;
import com.github.dtprj.dongting.raft.rpc.AdminConfigChangeProcessor;
import com.github.dtprj.dongting.raft.rpc.AdminGroupAndNodeProcessor;
import com.github.dtprj.dongting.raft.rpc.AdminTransferLeaderProcessor;
import com.github.dtprj.dongting.raft.rpc.AppendProcessor;
import com.github.dtprj.dongting.raft.rpc.NodePingProcessor;
import com.github.dtprj.dongting.raft.rpc.QueryStatusProcessor;
import com.github.dtprj.dongting.raft.rpc.RaftSequenceProcessor;
import com.github.dtprj.dongting.raft.rpc.TransferLeaderProcessor;
import com.github.dtprj.dongting.raft.rpc.VoteProcessor;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.RaftLog;
import com.github.dtprj.dongting.raft.store.StatusManager;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * The caller must never reuse a groupId for different data on the same RaftServer, even after removal.
 *
 * @author huangli
 */
public class RaftServer extends AbstractLifeCircle implements ChannelListener {
    private static final DtLog log = DtLogs.getLogger(RaftServer.class);
    private final RaftFactory raftFactory;

    private final NioServer nioServer;
    private final NioClient nioClient;

    private volatile boolean allGroupReady;

    private final ConcurrentHashMap<Integer, RaftGroupImpl> raftGroups = new ConcurrentHashMap<>();

    private final RaftServerConfig serverConfig;

    private final NodeManager nodeManager;

    private final ExecutorService sharedIoExecutor;

    private Runnable persistConfigTask;

    // indicate each group has enough members (>= elect quorum) raft ping ok
    private final CompletableFuture<Void> allMemberReadyFuture = new CompletableFuture<>();

    // indicate each group has applied groupReadyIndex, and serviceNioServer started
    private final CompletableFuture<Void> allGroupReadyFuture = new CompletableFuture<>();

    private final Set<RaftSequenceProcessor<?>> raftSequenceProcessors = new HashSet<>();

    final Consumer<RaftGroupImpl> groupCustomizer;

    public RaftServer(RaftServerConfig serverConfig, List<RaftGroupConfig> groupConfig, RaftFactory raftFactory) {
        this(serverConfig, groupConfig, raftFactory, null);
    }

    RaftServer(RaftServerConfig serverConfig, List<RaftGroupConfig> groupConfig, RaftFactory raftFactory,
               Consumer<RaftGroupImpl> groupCustomizer) {
        Objects.requireNonNull(serverConfig);
        Objects.requireNonNull(groupConfig);
        Objects.requireNonNull(raftFactory);
        this.serverConfig = serverConfig;
        this.raftFactory = raftFactory;
        this.groupCustomizer = groupCustomizer;

        Objects.requireNonNull(serverConfig.servers);
        DtUtil.checkPositive(serverConfig.nodeId, "id");
        DtUtil.checkPositive(serverConfig.replicatePort, "replicatePort");

        List<RaftNode> allRaftServers = RaftNode.parseServers(serverConfig.servers);
        HashSet<Integer> allNodeIds = new HashSet<>();
        HashSet<HostPort> allNodeHosts = new HashSet<>();
        for (RaftNode rn : allRaftServers) {
            if (!allNodeIds.add(rn.nodeId)) {
                throw new IllegalArgumentException("duplicate server id: " + rn.nodeId);
            }
            if (!allNodeHosts.add(rn.hostPort)) {
                throw new IllegalArgumentException("duplicate server host: " + rn.hostPort);
            }
        }
        if (!allNodeIds.contains(serverConfig.nodeId)) {
            throw new IllegalArgumentException("self id not found in servers list: " + serverConfig.nodeId);
        }

        NioClientConfig repClientConfig = new NioClientConfig();
        repClientConfig.name = "RaftRepClient" + serverConfig.nodeId;
        repClientConfig.connectRetryIntervals = null; //use node ping
        setupNioConfig(repClientConfig);
        repClientConfig.poolFactory = raftFactory.getPoolFactory();
        customReplicateNioClient(repClientConfig);
        nioClient = new NioClient(repClientConfig);

        NioServerConfig nioServerConfig = new NioServerConfig();
        if (serverConfig.servicePort > 0) {
            nioServerConfig.ports = new int[]{serverConfig.replicatePort, serverConfig.servicePort};
        } else {
            nioServerConfig.port = serverConfig.replicatePort;
        }
        nioServerConfig.name = "RaftNioServer" + serverConfig.nodeId;
        nioServerConfig.bizThreads = 1;
        setupNioConfig(nioServerConfig);
        nioServerConfig.perfCallback = new DefaultRpcPerf();
        nioServerConfig.poolFactory = raftFactory.getPoolFactory();
        customReplicateNioServer(nioServerConfig);
        nioServerConfig.channelListeners.add(this);
        nioServer = new NioServer(nioServerConfig);

        nodeManager = new NodeManager(serverConfig, allRaftServers, nioClient,
                RaftUtil.getElectQuorum(allRaftServers.size()), nioServer);

        nioServer.register(Commands.NODE_PING, new NodePingProcessor(nodeManager, serverConfig));
        AppendProcessor appendProcessor = new AppendProcessor(this);
        addRaftGroupProcessor(nioServer, Commands.RAFT_APPEND_ENTRIES, appendProcessor);
        addRaftGroupProcessor(nioServer, Commands.RAFT_INSTALL_SNAPSHOT, appendProcessor);
        addRaftGroupProcessor(nioServer, Commands.RAFT_REQUEST_VOTE, new VoteProcessor(this));
        nioServer.register(Commands.RAFT_ADMIN_TRANSFER_LEADER, new AdminTransferLeaderProcessor(this));
        addRaftGroupProcessor(nioServer, Commands.RAFT_TRANSFER_LEADER, new TransferLeaderProcessor(this));
        QueryStatusProcessor queryStatusProcessor = new QueryStatusProcessor(this);
        addRaftGroupProcessor(nioServer, Commands.RAFT_QUERY_STATUS, queryStatusProcessor);
        AdminConfigChangeProcessor adminConfigChangeProcessor = new AdminConfigChangeProcessor(this);
        nioServer.register(Commands.RAFT_ADMIN_PREPARE_CHANGE, adminConfigChangeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_COMMIT_CHANGE, adminConfigChangeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_ABORT_CHANGE, adminConfigChangeProcessor);
        AdminGroupAndNodeProcessor adminGroupAndNodeProcessor = new AdminGroupAndNodeProcessor(this, nodeManager, raftFactory);
        nioServer.register(Commands.RAFT_ADMIN_ADD_GROUP, adminGroupAndNodeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_REMOVE_GROUP, adminGroupAndNodeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_ADD_NODE, adminGroupAndNodeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_REMOVE_NODE, adminGroupAndNodeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_LIST_NODES, adminGroupAndNodeProcessor);
        nioServer.register(Commands.RAFT_ADMIN_LIST_GROUPS, adminGroupAndNodeProcessor);

        AtomicInteger count = new AtomicInteger();
        this.sharedIoExecutor = Executors.newFixedThreadPool(serverConfig.blockIoThreads,
                r -> new Thread(r, "raft-io-" + count.incrementAndGet()));

        createRaftGroups(serverConfig, groupConfig, allNodeIds);
    }

    @Override
    public void onConnected(DtChannel dtc) {
    }

    @Override
    public void onDisconnected(DtChannel dtc) {
        // run in io thread, must not block
        if (getStatus() > STATUS_RUNNING || dtc.getLocalPort() != serverConfig.servicePort) {
            return;
        }
        for (RaftGroupImpl g : raftGroups.values()) {
            try {
                g.getStateMachine().onChannelDisconnected(dtc);
            } catch (Throwable e) {
                log.error("onChannelDisconnected error. groupId={}", g.groupId, e);
            }
        }
    }

    public void addRaftGroupProcessor(NioServer nioServer, int command, RaftSequenceProcessor<?> processor) {
        // use io executor
        nioServer.register(command, processor, null);
        raftSequenceProcessors.add(processor);
    }

    private void setupNioConfig(NioConfig nc) {
        nc.maxOutRequests = 0;
        nc.maxOutBytes = 0;
        nc.maxInRequests = 0;
        nc.maxInBytes = 0;
        nc.maxBodySize = 16 * 1024 * 1024;
        nc.maxPacketSize = nc.maxBodySize + NioNet.SIZE_DELTA;
        nc.decodeContextFactory = DecodeContextEx::new;
    }

    protected void customReplicateNioClient(@SuppressWarnings("unused") NioClientConfig c) {
    }

    protected void customReplicateNioServer(@SuppressWarnings("unused") NioServerConfig c) {
    }

    private void createRaftGroups(RaftServerConfig serverConfig,
                                  List<RaftGroupConfig> groupConfig, HashSet<Integer> allNodeIds) {
        for (RaftGroupConfig rgc : groupConfig) {
            if (raftGroups.get(rgc.groupId) != null) {
                throw new IllegalArgumentException("duplicate group id: " + rgc.groupId);
            }
            RaftGroupImpl g = createRaftGroup(serverConfig, allNodeIds, rgc);
            raftGroups.put(rgc.groupId, g);
        }
    }

    private RaftGroupImpl createRaftGroup(RaftServerConfig serverConfig, Set<Integer> allNodeIds, RaftGroupConfig rgc) {
        Objects.requireNonNull(rgc.nodeIdOfMembers);

        GroupComponents gc = new GroupComponents();

        Set<Integer> nodeIdOfMembers = parseMemberIds(allNodeIds, rgc.nodeIdOfMembers, rgc.groupId);
        if (nodeIdOfMembers.isEmpty()) {
            throw new IllegalArgumentException("no member in group: " + rgc.groupId);
        }

        Set<Integer> nodeIdOfObservers;
        if (rgc.nodeIdOfObservers != null && !rgc.nodeIdOfObservers.trim().isEmpty()) {
            nodeIdOfObservers = parseMemberIds(allNodeIds, rgc.nodeIdOfObservers, rgc.groupId);
            for (int id : nodeIdOfMembers) {
                if (nodeIdOfObservers.contains(id)) {
                    throw new IllegalArgumentException("member and observer has same node: " + id);
                }
            }
        } else {
            nodeIdOfObservers = Collections.emptySet();
        }

        boolean isMember = nodeIdOfMembers.contains(serverConfig.nodeId);
        boolean isObserver = nodeIdOfObservers.contains(serverConfig.nodeId);
        if (!isMember && !isObserver) {
            log.warn("node {} is not member or observer of group {}", serverConfig.nodeId, rgc.groupId);
        }

        Dispatcher dispatcher = raftFactory.createDispatcher(serverConfig, rgc);
        RaftStatusImpl raftStatus = new RaftStatusImpl(rgc.groupId, dispatcher.ts);
        FiberGroup fiberGroup = new FiberGroup("group-" + rgc.groupId, dispatcher, raftStatus);
        raftStatus.fiberGroup = fiberGroup;
        raftStatus.nioServer = nioServer;
        raftStatus.tailCache = new TailCache(rgc, raftStatus);
        raftStatus.nodeIdOfMembers = nodeIdOfMembers;
        raftStatus.nodeIdOfObservers = nodeIdOfObservers;

        RaftGroupConfigEx rgcEx = createGroupConfigEx(rgc, raftStatus, fiberGroup);

        gc.serverConfig = serverConfig;
        gc.groupConfig = rgcEx;
        gc.raftStatus = raftStatus;
        gc.fiberGroup = fiberGroup;

        StateMachine stateMachine = raftFactory.createStateMachine(rgcEx);
        StatusManager statusManager = new StatusManager(rgcEx);
        RaftLog raftLog = raftFactory.createRaftLog(rgcEx, statusManager, stateMachine);

        ApplyManager applyManager = new ApplyManager(gc);
        CommitManager commitManager = new CommitManager(gc);
        ReplicateManager replicateManager = new ReplicateManager(nioClient, gc);
        MemberManager memberManager = new MemberManager(nioClient, gc, this::runPersistConfigTask);
        LinearTaskRunner linearTaskRunner = new LinearTaskRunner(gc);
        VoteManager voteManager = new VoteManager(nioClient, gc);

        gc.raftLog = raftLog;
        gc.stateMachine = stateMachine;
        gc.memberManager = memberManager;
        gc.replicateManager = replicateManager;
        gc.voteManager = voteManager;
        gc.commitManager = commitManager;
        gc.applyManager = applyManager;
        gc.nodeManager = nodeManager;
        gc.snapshotManager = Objects.requireNonNull(
                raftFactory.createSnapshotManager(rgcEx, stateMachine, applyManager::requestTakeSnapshot));
        gc.statusManager = statusManager;
        gc.linearTaskRunner = linearTaskRunner;
        gc.raftFactory = raftFactory;

        applyManager.postInit();
        commitManager.postInit();
        replicateManager.postInit();
        memberManager.postInit();
        voteManager.postInit();
        linearTaskRunner.postInit();

        RaftGroupImpl g = new RaftGroupImpl(gc);
        if (groupCustomizer != null) {
            groupCustomizer.accept(g);
        }
        // register before the group is published, so any stop request can start the callback
        fiberGroup.shutdownCallback = new ShutdownFiberFrame(g);
        stateMachine.setRaftGroup(g);
        stateMachine.checkNioConfig(nioServer.getConfig());
        stateMachine.checkNioConfig(nioClient.getConfig());
        return g;
    }

    private RaftGroupConfigEx createGroupConfigEx(RaftGroupConfig rgc, RaftStatusImpl raftStatus,
                                                  FiberGroup fiberGroup) {
        RaftGroupConfigEx rgcEx = (RaftGroupConfigEx) rgc;
        int maxLogItemSize = Math.min(nioServer.getConfig().maxBodySize,
                nioClient.getConfig().maxBodySize) - NioNet.SIZE_DELTA;
        if (rgc.singleReplicateLimit > maxLogItemSize) {
            throw new IllegalArgumentException("singleReplicateLimit too large: "
                    + rgc.singleReplicateLimit + ", group=" + rgc.groupId);
        }
        if (rgc.replicateSnapshotBufferSize > maxLogItemSize) {
            throw new IllegalArgumentException("replicateSnapshotBufferSize too large: "
                    + rgc.replicateSnapshotBufferSize + ", group=" + rgc.groupId);
        }
        rgcEx.maxLogItemSize = maxLogItemSize;

        rgcEx.ts = raftStatus.ts;
        rgcEx.raftStatus = raftStatus;
        rgcEx.fiberGroup = fiberGroup;
        if (raftFactory.useSharedIoExecutor()) {
            rgcEx.blockIoExecutor = sharedIoExecutor;
        } else {
            rgcEx.blockIoExecutor = raftFactory.createBlockIoExecutor(serverConfig, rgcEx);
        }
        rgcEx.raftServer = this;
        return rgcEx;
    }

    private static Set<Integer> parseMemberIds(Set<Integer> allNodeIds, String str, int groupId) {
        Set<Integer> s = new HashSet<>();
        String[] membersStr = str.split(",");
        for (String idStr : membersStr) {
            int id = Integer.parseInt(idStr.trim());
            if (!allNodeIds.contains(id)) {
                throw new IllegalArgumentException("member id " + id + " not in server list: groupId=" + groupId);
            }
            if (!s.add(id)) {
                throw new IllegalArgumentException("duplicated raft member id " + id + ".  groupId=" + groupId);
            }
        }
        return s;
    }

    @Override
    protected void doStart() {
        try {
            // start replicate server and client
            nioServer.start();
            nioServer.getConfig().perfCallback.start();
            nioClient.start(); // has no servers now

            // sync but should complete soon
            nodeManager.initNodes();

            // start all fiber group
            ArrayList<CompletableFuture<Void>> futures = new ArrayList<>();
            raftGroups.forEach((groupId, g) -> {
                GroupComponents gc = g.groupComponents;
                // nodeManager.getAllNodesEx() is not thread safe
                gc.memberManager.init();

                FiberGroup fg = gc.fiberGroup;
                raftFactory.startDispatcher(fg.dispatcher);
                CompletableFuture<Void> f = fg.dispatcher.startGroup(fg);
                futures.add(f);
            });
            // should complete soon, so we wait here
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(5, TimeUnit.SECONDS);

            // init raft log and state machine, async in raft thread
            futures.clear();
            raftGroups.forEach((groupId, g) -> {
                initRaftGroup(g);
                futures.add(g.groupComponents.raftStatus.initFuture);
            });
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).whenComplete((v, ex) -> {
                if (ex != null) {
                    finishAllMemberReadyFuture(ex);
                } else if (checkStartStatus()) {
                    startNodePing();
                }
            });
        } catch (Exception e) {
            log.error("start raft server failed", e);
            throw new RaftException(e);
        }
    }

    private boolean checkStartStatus() {
        if (status > STATUS_RUNNING) {
            IllegalStateException ex = new IllegalStateException("server is not running: " + status);
            if (!allMemberReadyFuture.isDone()) {
                allMemberReadyFuture.completeExceptionally(ex);
            }
            if (!allGroupReadyFuture.isDone()) {
                allGroupReadyFuture.completeExceptionally(ex);
            }
            return false;
        }
        return true;
    }

    private void initRaftGroup(RaftGroupImpl g) {
        GroupComponents gc = g.groupComponents;
        InitFiberFrame initFiberFrame = new InitFiberFrame(g, raftSequenceProcessors);
        Fiber initFiber = new Fiber("init-raft-group-" + g.getGroupId(),
                gc.fiberGroup, initFiberFrame);
        if (!gc.fiberGroup.fireFiber(initFiber)) {
            throw new GroupStopException("fire init fiber failed");
        }
    }

    private void startNodePing() {
        try {
            nodeManager.start();
            nodeManager.getNodePingReadyFuture().whenComplete((v, ex) -> {
                if (ex != null) {
                    finishAllMemberReadyFuture(ex);
                } else if (checkStartStatus()) {
                    startMemberPing();
                }
            });
        } catch (Exception e) {
            log.error("start node manager failed", e);
            finishAllMemberReadyFuture(e);
        }
    }

    private void startMemberPing() {
        try {
            ArrayList<CompletableFuture<Void>> futures = new ArrayList<>();
            raftGroups.forEach((groupId, g) -> futures.add(startMemberPing(g)));

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).whenComplete((v, ex) -> {
                if (ex != null) {
                    finishAllMemberReadyFuture(ex);
                } else if (checkStartStatus()) {
                    finishAllMemberReadyFuture(null);
                }
            });
        } catch (Exception e) {
            log.error("start raft groups failed", e);
            finishAllMemberReadyFuture(e);
        }
    }

    private void finishAllMemberReadyFuture(Throwable ex) {
        if (ex != null) {
            allMemberReadyFuture.completeExceptionally(ex);
            allGroupReadyFuture.completeExceptionally(ex);
            return;
        }
        if (allMemberReadyFuture.isDone()) {
            BugLog.log("allMemberReadyFuture is done");
            return;
        }
        try {
            log.info("all group member check ready");
            allMemberReadyFuture.complete(null);
            ArrayList<CompletableFuture<Void>> futures = new ArrayList<>();
            DtTime deadline = new DtTime(1000, TimeUnit.DAYS);
            raftGroups.forEach((groupId, g) -> {
                RaftShareStatus ss = g.groupComponents.raftStatus.getShareStatus();
                if (!ss.groupReady && ss.role != RaftRole.none) {
                    futures.add(g.groupComponents.applyManager.addToWaitReadyQueueFromAnyThread(deadline));
                }
            });

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).whenComplete((v, ex2) -> {
                if (ex2 != null) {
                    allGroupReadyFuture.completeExceptionally(ex2);
                } else if (checkStartStatus()) {
                    allGroupReady = true;
                    log.info("all group ready");
                    allGroupReadyFuture.complete(null);
                }
            });
        } catch (Exception e) {
            log.error("start raft groups failed", e);
            allGroupReadyFuture.completeExceptionally(e);
        }
    }

    private CompletableFuture<Void> startMemberPing(RaftGroupImpl g) {
        GroupComponents gc = g.groupComponents;
        if (!gc.fiberGroup.fireFiber(gc.memberManager.createRaftPingFiber())) {
            return CompletableFuture.failedFuture(new GroupStopException("fire raft ping fiber failed"));
        }
        return gc.memberManager.getPingReadyFuture();
    }

    @SuppressWarnings("unused")
    public CompletableFuture<Void> getAllMemberReadyFuture() {
        return allMemberReadyFuture;
    }

    public CompletableFuture<Void> getAllGroupReadyFuture() {
        return allGroupReadyFuture;
    }

    @Override
    protected void doStop(DtTime timeout, boolean force) {
        try {
            pushServerStopEvent();
            ArrayList<CompletableFuture<Void>> futures = new ArrayList<>();
            raftGroups.forEach((groupId, g) -> {
                stopGroup(g, timeout, g.groupComponents.groupConfig.saveSnapshotWhenClose);
                futures.add(g.fiberGroup.shutdownFuture);
            });

            try {
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                        .get(timeout.rest(TimeUnit.MILLISECONDS), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                throw new RaftException(e);
            } finally {
                nodeManager.stop(timeout, true);
                if (nioServer != null) {
                    nioServer.getConfig().perfCallback.shutdown();
                    nioServer.stop(timeout);
                }
                if (nioClient != null) {
                    nioClient.stop(timeout, true);
                }
            }
            sharedIoExecutor.shutdown();
        } catch (RuntimeException | Error e) {
            log.error("stop raft server failed", e);
            throw e;
        }
    }

    // push before nioServer stops; group stop events are not sent in this case
    private void pushServerStopEvent() {
        try {
            if (nioServer == null || serverConfig.servicePort <= 0) {
                return;
            }
            RaftServerEventPush push = new RaftServerEventPush(0, serverConfig.nodeId,
                    RaftServerEventPush.EVENT_SERVER_STOP);
            for (DtChannel dtc : nioServer.getClients().values()) {
                if (dtc.getLocalPort() != serverConfig.servicePort) {
                    // replicate port channels are raft peers, not kv clients
                    continue;
                }
                if (!dtc.getChannel().isOpen()) {
                    continue;
                }
                SimpleWritePacket p = new SimpleWritePacket(Commands.RAFT_SERVER_EVENT_PUSH, push);
                nioServer.sendOneWay(dtc, p, new DtTime(3, TimeUnit.SECONDS), (result, ex) -> {
                    if (ex != null) {
                        log.warn("push server stop event failed: remote={}, ex={}", dtc.getRemoteAddr(), ex.toString());
                    }
                });
            }
        } catch (Throwable e) {
            log.error("push server stop event failed", e);
        }
    }

    private void stopGroup(RaftGroupImpl g, DtTime timeout, boolean saveSnapshot) {
        g.fiberGroup.fireFiber("shutdown" + g.getGroupId(), new SimpleFrame<>("shutdownGroup", frame -> {
            if (frame.isGroupShouldStopPlain()) {
                return Fiber.frameReturn();
            }

            if (g.fiberGroup.shutdownCallback != null) {
                ShutdownFiberFrame f = (ShutdownFiberFrame) g.fiberGroup.shutdownCallback;
                f.timeout = timeout;
                f.saveSnapshot = saveSnapshot;
            }

            // fireFiber run in current thread, so shouldStop set immediately here
            g.fiberGroup.requestShutdown();
            return Fiber.frameReturn();
        }));

    }

    /**
     * ADMIN API. This method is idempotent and may block. When complete the new node is connected.
     * If the node is already in node list and connected, the future complete normally immediately.
     */
    public CompletableFuture<Void> addNode(RaftNode node) {
        return nodeManager.addNode(node).handle((v, ex) -> {
            log.info("add node {}, success={}", node, ex == null);
            if (ex == null) {
                runPersistConfigTask();
            }
            return null;
        });
    }

    /**
     * ADMIN API. This method is idempotent and may block. If the node is node in node list, complete normally immediately.
     * If the node is referenced by any raft member, the future complete exceptionally.
     */
    public CompletableFuture<Void> removeNode(int nodeId) {
        CompletableFuture<Void> f = nodeManager.removeNode(nodeId);
        f.whenComplete((v, ex) -> {
            log.info("remove node {}, success={}", nodeId, ex == null);
            if (ex == null) {
                runPersistConfigTask();
            }
        });
        return f;
    }

    /**
     * ADMIN API. This method is NOT idempotent.
     * <p>
     * The return future complete when the group is added, but the group may not be ready,
     * you should check the group status to make sure it's ready.
     *
     */
    public CompletableFuture<Void> addGroup(RaftGroupConfig groupConfig) {
        CompletableFuture<Void> f = new CompletableFuture<>();
        try {
            if (status != STATUS_RUNNING) {
                f.completeExceptionally(new RaftException("raft server is not running"));
                return f;
            }
            if (raftGroups.get(groupConfig.groupId) != null) {
                f.completeExceptionally(new RaftException("group already exist: " + groupConfig.groupId));
                return f;
            }
            RaftGroupImpl g;
            nodeManager.getLock().lock();
            try {
                g = createRaftGroup(serverConfig, nodeManager.getAllNodeIdsInLock(), groupConfig);
            } finally {
                nodeManager.getLock().unlock();
            }
            raftGroups.put(groupConfig.groupId, g);
            runPersistConfigTask();

            g.groupComponents.memberManager.init();

            GroupComponents gc = g.groupComponents;
            FiberGroup fg = gc.fiberGroup;
            raftFactory.startDispatcher(fg.dispatcher);
            CompletableFuture<Void> startGroupFuture = fg.dispatcher.startGroup(fg);


            startGroupFuture.whenComplete((v, startEx) -> {
                if (startEx != null) {
                    f.completeExceptionally(startEx);
                } else {
                    RaftStatusImpl raftStatus = g.groupComponents.raftStatus;
                    try {
                        initRaftGroup(g);
                    } catch (Throwable e) {
                        log.error("fire init fiber fail, groupId={}", groupConfig.groupId, e);
                        raftStatus.markInit(true);
                        raftStatus.copyShareStatus();
                        raftStatus.initFuture.completeExceptionally(e);
                        f.completeExceptionally(e);
                        return;
                    }
                    f.complete(null);
                    raftStatus.initFuture.whenComplete((vv, initEx) -> {
                        if (initEx != null) {
                            log.error("add group init fail", initEx);
                        } else {
                            log.info("add group init success. groupId={}", groupConfig.groupId);
                            startMemberPing(g);
                        }
                    });
                }
            });
        } catch (RuntimeException | Error e) {
            f.completeExceptionally(e);
        }
        return f;
    }

    /**
     * ADMIN API. This method is idempotent.
     * The return future completes when the remove/stop request is fired; the caller should
     * poll the group status to know when the group is stopped and removed.
     */
    public CompletableFuture<Void> removeGroup(int groupId, boolean saveSnapshot, DtTime shutdownTimeout) {
        DtUtil.checkPositive(groupId, "groupId");
        RaftGroupImpl g = raftGroups.get(groupId);
        if (g == null) {
            log.warn("group {} not exist", groupId);
            return CompletableFuture.completedFuture(null);
        }
        if (status != STATUS_RUNNING) {
            return CompletableFuture.failedFuture(new RaftException("raft server is not running"));
        }
        // register cleanup before the shouldStop check, so a self-stopping group is also removed
        g.fiberGroup.shutdownFuture.thenRun(() -> {
            if (raftGroups.remove(groupId, g)) {
                runPersistConfigTask();
            }
        });
        if (g.groupComponents.raftStatus.getShareStatus().shouldStop) {
            log.warn("group {} is stopping or stopped", groupId);
            return CompletableFuture.completedFuture(null);
        }
        stopGroup(g, shutdownTimeout, saveSnapshot);
        return CompletableFuture.completedFuture(null);
    }

    public RaftGroup getRaftGroup(int groupId) {
        DtUtil.checkPositive(groupId, "groupId");
        return raftGroups.get(groupId);
    }

    public RaftServerConfig getServerConfig() {
        return serverConfig;
    }

    public NioServer getNioServer() {
        return nioServer;
    }

    public NodeManager getNodeManager() {
        return nodeManager;
    }

    public boolean isAllGroupReady() {
        return allGroupReady;
    }

    public int[] getAllGroupIds() {
        return raftGroups.keySet().stream().mapToInt(Integer::intValue).toArray();
    }

    public ConcurrentHashMap<Integer, RaftGroupImpl> getRaftGroups() {
        return raftGroups;
    }

    private void runPersistConfigTask() {
        if (persistConfigTask != null) {
            persistConfigTask.run();
        }
    }

    /**
     * The task may be invoked in fiber dispatcher threads, so it must not block.
     */
    public void setPersistConfigTask(Runnable persistConfigTask) {
        this.persistConfigTask = persistConfigTask;
    }

    public ExecutorService getSharedIoExecutor() {
        return sharedIoExecutor;
    }
}
