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

import com.github.dtprj.dongting.buf.DefaultPoolFactory;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.server.DtKV;
import com.github.dtprj.dongting.dtkv.server.KvServerConfig;
import com.github.dtprj.dongting.dtkv.server.KvServerUtil;
import com.github.dtprj.dongting.fiber.Dispatcher;
import com.github.dtprj.dongting.perf.DefaultKvPerf;
import com.github.dtprj.dongting.raft.admin.AdminRaftClient;
import com.github.dtprj.dongting.raft.impl.GroupComponents;
import com.github.dtprj.dongting.raft.impl.ImplAccessor;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.StatusFile;
import com.github.dtprj.dongting.raft.store.StatusManager;
import com.github.dtprj.dongting.raft.test.MockExecutors;
import com.github.dtprj.dongting.raft.test.TestUtil;
import com.github.dtprj.dongting.test.TestDir;
import com.github.dtprj.dongting.test.TestPorts;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntUnaryOperator;
import java.util.zip.CRC32C;

import static com.github.dtprj.dongting.test.Tick.tick;

/**
 * @author huangli
 */
public class ServerTestBase {

    private final boolean openServicePort;

    private static final DefaultKvPerf kvPerf = new DefaultKvPerf();

    protected boolean startAfterCreate = true;
    protected int initTerm = 0;
    protected int initVoteFor = 0;
    protected int initRaftClusterId = 0;
    protected long initCommitIndex = 0;
    protected boolean initSnapshot = false;
    protected int groupId = 1;

    protected long electTimeout = 30;
    protected long rpcTimeout = 100;

    protected int idxCacheSize = 128;
    protected int idxFlushThreshold = 64;
    protected int idxItemsPerFile = 1024;
    protected int logFileSize = 512 * 1024;

    protected final Map<String, String> dirMap = new ConcurrentHashMap<>();

    // temp ports, shared by all tests in this jvm, like the old fixed ports
    protected int replicatePort(int nodeId) {
        return TestPorts.getPort(2 * nodeId);
    }

    protected int servicePort(int nodeId) {
        return TestPorts.getPort(2 * nodeId + 1);
    }

    protected String replicateServers(int... nodeIds) {
        return buildServers(this::replicatePort, nodeIds);
    }

    protected String serviceServers(int... nodeIds) {
        return buildServers(this::servicePort, nodeIds);
    }

    private static String buildServers(IntUnaryOperator port, int... nodeIds) {
        StringBuilder sb = new StringBuilder();
        for (int nodeId : nodeIds) {
            if (sb.length() > 0) {
                sb.append(';');
            }
            sb.append(nodeId).append(",127.0.0.1:").append(port.applyAsInt(nodeId));
        }
        return sb.toString();
    }

    public ServerTestBase(boolean openServicePort) {
        this.openServicePort = openServicePort;
    }

    public ServerTestBase() {
        this(true);
    }

    @BeforeAll
    public static void beforeAll() {
        kvPerf.start();
    }

    @AfterAll
    public static void before() {
        kvPerf.shutdown();
    }

    @BeforeEach
    public void init() {
        dirMap.clear();
    }

    protected static class ServerInfo {
        public RaftServer raftServer;
        public int nodeId;
        public RaftGroupImpl group;
        public GroupComponents gc;
    }

    protected ServerInfo createServer(int nodeId, String servers, String nodeIdOfMembers,
                                      String nodeIdOfObservers) throws Exception {
        RaftServerConfig serverConfig = new RaftServerConfig();
        serverConfig.servers = servers;
        serverConfig.nodeId = nodeId;
        serverConfig.replicatePort = replicatePort(nodeId);
        serverConfig.pingInterval = tick(1);
        if (openServicePort) {
            serverConfig.servicePort = servicePort(nodeId);
        }
        serverConfig.electTimeout = tick(electTimeout);
        serverConfig.heartbeatInterval = (long) (serverConfig.electTimeout * 0.4);
        serverConfig.rpcTimeout = tick(rpcTimeout);

        RaftGroupConfig groupConfig = config(nodeId, groupId, nodeIdOfMembers, nodeIdOfObservers);

        DefaultRaftFactory raftFactory = createRaftFactory(nodeId);

        RaftServer raftServer = new RaftServer(serverConfig, Collections.singletonList(groupConfig),
                raftFactory, g -> {
            ImplAccessor.updateMemberManager(g.groupComponents.memberManager);
            ImplAccessor.updateVoteManager(g.groupComponents.voteManager);
        });
        if (openServicePort) {
            KvServerUtil.initKvServer(raftServer, kvPerf);
        }

        RaftGroupImpl g = (RaftGroupImpl) raftServer.getRaftGroup(groupId);
        GroupComponents gc = g.groupComponents;

        if (initTerm > 0 || initVoteFor > 0 || initCommitIndex > 0 || initSnapshot || initRaftClusterId != 0) {
            File dir = new File(groupConfig.dataDir);
            //noinspection ResultOfMethodCallIgnored
            dir.mkdirs();
            File file = new File(dir, groupConfig.statusFile);
            ByteBuffer buf = ByteBuffer.allocate(StatusFile.MAX_FILE_LEN);
            Map<String, String> props = new HashMap<>();
            props.put(StatusManager.CURRENT_TERM, String.valueOf(initTerm));
            props.put(StatusManager.VOTED_FOR, String.valueOf(initVoteFor));
            props.put(StatusManager.RAFT_CLUSTER_ID, String.valueOf(initRaftClusterId));
            props.put(StatusManager.COMMIT_INDEX, String.valueOf(initCommitIndex));
            props.put(StatusManager.INSTALL_SNAPSHOT, String.valueOf(initSnapshot));
            StatusFile.writeToBuffer(props, buf, new CRC32C());
            RandomAccessFile raf = new RandomAccessFile(file, "rw");
            raf.write(buf.array(), 0, buf.limit());
            raf.close();
        }

        if (startAfterCreate) {
            raftServer.start();
        }

        ServerInfo serverInfo = new ServerInfo();
        serverInfo.raftServer = raftServer;
        serverInfo.nodeId = nodeId;
        serverInfo.group = g;
        serverInfo.gc = gc;

        return serverInfo;
    }

    private RaftGroupConfig config(int nodeId, int groupId, String nodeIdOfMembers, String nodeIdOfObservers) {
        RaftGroupConfig groupConfig = RaftGroupConfig.newInstance(groupId, nodeIdOfMembers, nodeIdOfObservers);
        String mapKey = groupId + "-" + nodeId;
        groupConfig.dataDir = dirMap.computeIfAbsent(mapKey, k -> TestDir.testDir("raftlog") + "-" + k);
        groupConfig.saveSnapshotWhenClose = false;
        // groupConfig.syncForce = false;
        config(groupConfig);
        // runtime groups (serverAddGroup) need test file sizes too; product defaults (1GB/256MB) saturate slow disks
        groupConfig.idxCacheSize = idxCacheSize;
        groupConfig.idxFlushThreshold = idxFlushThreshold;
        groupConfig.idxItemsPerFile = idxItemsPerFile;
        groupConfig.logFileSize = logFileSize;
        return groupConfig;
    }

    protected void config(RaftGroupConfig config) {
    }

    protected void config(KvServerConfig config) {
    }

    protected StateMachine createStateMachine(RaftGroupConfigEx groupConfig) {
        KvServerConfig config = new KvServerConfig();
        config(config);
        return new DtKV(groupConfig, config);
    }

    private DefaultRaftFactory createRaftFactory(int nodeId) {
        return new DefaultRaftFactory(DefaultPoolFactory.INSTANCE) {
            @Override
            public StateMachine createStateMachine(RaftGroupConfigEx groupConfig) {
                return ServerTestBase.this.createStateMachine(groupConfig);
            }

            @Override
            public Dispatcher createDispatcher(RaftServerConfig serverConfig, RaftGroupConfig groupConfig) {
                // we start multi nodes in same jvm, so use node id as part of dispatcher name
                return new Dispatcher("n" + nodeId + "-g" + groupConfig.groupId +
                        "-dispatcher", poolFactory, groupConfig.perfCallback);
            }

            @Override
            public ExecutorService createBlockIoExecutor(RaftServerConfig serverConfig, RaftGroupConfigEx groupConfig) {
                return MockExecutors.ioExecutor();
            }

            @Override
            public RaftGroupConfig createConfig(int groupId, String nodeIdOfMembers, String nodeIdOfObservers,
                                                String stateMachine) {
                return config(nodeId, groupId, nodeIdOfMembers, nodeIdOfObservers);
            }
        };
    }

    protected void waitStart(ServerInfo si) throws Exception {
        si.raftServer.getAllGroupReadyFuture().get(5, TimeUnit.SECONDS);
    }

    protected void waitStop(ServerInfo si) {
        if (si != null && si.raftServer.getStatus() >= AbstractLifeCircle.STATUS_STARTING) {
            TestUtil.stop(si.raftServer);
        }
    }

    protected ServerInfo waitLeaderElectAndGetLeaderId(int groupId, ServerInfo... servers) {
        AtomicReference<ServerInfo> si = new AtomicReference<>();
        int[] dualLeaderCount = {0};
        WaitUtil.waitUtil(() -> {
            int leader = 0;
            for (ServerInfo server : servers) {
                if (server.raftServer.getRaftGroup(groupId).isLeader()) {
                    leader++;
                    si.set(server);
                }
            }
            if (leader > 1) {
                // may be a transient during leader change, persistent dual leader is a bug
                if (++dualLeaderCount[0] > 200) {
                    throw new RuntimeException("more than one leader");
                }
                return false;
            }
            return leader == 1;
        });
        return si.get();
    }

    protected void transferLeaderTo(AdminRaftClient adminClient, int newLeaderId, ServerInfo... servers)
            throws Exception {
        ServerInfo current = waitLeaderElectAndGetLeaderId(groupId, servers);
        if (current.nodeId != newLeaderId) {
            // inner timeout is shorter, so the rpc error is not masked by the outer get timeout
            adminClient.transferLeader(groupId, current.nodeId, newLeaderId,
                    new DtTime(4, TimeUnit.SECONDS)).get(5, TimeUnit.SECONDS);
        }
    }
}
