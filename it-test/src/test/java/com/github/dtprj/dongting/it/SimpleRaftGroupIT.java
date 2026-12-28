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
package com.github.dtprj.dongting.it;

import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.ProcessInfo;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.it.support.DtKvValidator;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.FileInputStream;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * This test start a 3-node RAFT cluster using Bootstrap,
 * verify leader election, and properly cleanup resources.
 *
 * @author huangli
 */
public class SimpleRaftGroupIT {
    private static final DtLog log = DtLogs.getLogger(SimpleRaftGroupIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};

    private static final long ELECT_TIMEOUT = 1500;
    private static final long RPC_TIMEOUT = 500;
    private static final long CONNECT_TIMEOUT = 500;
    private static final long HEARTBEAT_INTERVAL = 700;
    private static final long PING_INTERVAL = 700;
    private static final long WATCH_TIMEOUT = 5000;

    private static final long CLIENT_RPC_TIMEOUT = 2000;
    private static final long CLIENT_WATCH_HEARTBEAT_MILLIS = 1000;

    @Test
    void testDefaultGroups() throws Exception {
        int[] nodes = {1};
        File dirFile = TestDir.createTestDir(SimpleRaftGroupIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        String servers = ItUtil.formatReplicateServers(nodes);
        try (ItCluster cluster = new ItCluster(dir, nodes, nodes)) {
            ProcessConfig config = cluster.getConfigs().get(0);
            Properties props = new Properties();
            try (FileInputStream in = new FileInputStream(new File(ItUtil.findDistDir(), "conf/servers.properties"))) {
                props.load(in);
            }
            props.setProperty("servers", servers);
            props.setProperty("group.2.maxPullLimit", "1");
            ConfigFileGenerator.writeConfigFile(props, config.serversFile);

            cluster.start(tick(10));
            try (ClusterValidator validator = new ClusterValidator(cluster)) {
                validator.initialize(nodes, 1);
                validator.waitForClusterConsistency(1, nodes, tick(10));
                validator.waitForClusterConsistency(2, nodes, tick(10));
                KvClient kv = new KvClient();
                cluster.addClient(kv);
                MqClient mq = new MqClient(new MqClientConfig(), kv.getRaftClient());
                cluster.addClient(mq);
                kv.start();
                mq.start();
                kv.getRaftClient().clientAddNode(ItUtil.formatServiceServers(nodes));
                kv.getRaftClient().getGroupInfoManager().addOrUpdateGroup(1, nodes);
                kv.getRaftClient().getGroupInfoManager().addOrUpdateGroup(2, nodes);

                byte[] key = {1};
                byte[] value = {2, 3};
                kv.put(1, key, value);
                assertArrayEquals(value, kv.get(1, key).data);
                mq.send(2, new DtMsg(1, null, value));
                mq.send(2, new DtMsg(1, null, key));
                MqPullResp batch = mq.pull(2, 1, 0, 2, 1024, 0);
                assertEquals(1, batch.count);
                assertEquals(1, batch.maxSeq);
                assertArrayEquals(value, batch.records.get(0).body);
            }
        }
        ItUtil.deleteDir(dirFile);
    }

    /**
     * Test three-node cluster startup and leader election.
     * This is the first and reference integration test for the project.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testThreeNodeClusterStartupAndLeaderElection() throws Exception {
        File tempDirFile = TestDir.createTestDir(SimpleRaftGroupIT.class.getSimpleName());
        Path tempDir = tempDirFile.toPath();

        log.info("=== Starting " + SimpleRaftGroupIT.class.getSimpleName() + " ===");
        log.info("Temp directory: {}", tempDir);

        log.info("Step 1: Generating configuration files for 3-node cluster with optimized timeouts");
        try (ItCluster cluster = new ItCluster(new ConfigFileGenerator.ClusterConfigBuilder(
                ALL_NODE_IDS, ALL_NODE_IDS, tempDir,
                ItUtil.withSmallStorage(new GroupDefinition(GROUP_ID, DTKV, MEMBER_IDS, OBSERVER_IDS))
                        .override("watchTimeoutMillis", WATCH_TIMEOUT))
                .electTimeout(ELECT_TIMEOUT)
                .rpcTimeout(RPC_TIMEOUT)
                .connectTimeout(CONNECT_TIMEOUT)
                .heartbeatInterval(HEARTBEAT_INTERVAL)
                .pingInterval(PING_INTERVAL))) {
            log.info("Step 2: Starting all nodes");
            cluster.start(tick(10));

            for (int nodeId : ALL_NODE_IDS) {
                ProcessInfo processInfo = cluster.findNode(nodeId);
                assertNotNull(processInfo, "Process for node " + nodeId + " should be registered");
                assertTrue(processInfo.process.isAlive(),
                        "Process for node " + processInfo.config.nodeId + " should be alive");
            }

            try (ClusterValidator validator = new ClusterValidator(cluster)) {
                log.info("Step 3: Initializing AdminRaftClient and waiting for leader election");
                validator.initialize(ALL_NODE_IDS, GROUP_ID);

                log.info("Step 4: Waiting for leader election");
                int leaderId = validator.waitForClusterConsistency(GROUP_ID, ALL_NODE_IDS, tick(30));

                log.info("Step 5: Running DtKV functional tests");
                runDtKvFunctionalTests();

                log.info("Step 6: Killing leader and waiting for leader election");
                int oldLeaderId = leaderId;
                QueryStatusResp oldLeaderStatus = validator.queryNodeStatus(GROUP_ID, new int[]{oldLeaderId})
                        .get(oldLeaderId);
                assertNotNull(oldLeaderStatus, "Leader status should be available");
                int oldTerm = oldLeaderStatus.term;
                cluster.forceStopNode(oldLeaderId);

                int[] restMembers = IntStream.of(ALL_NODE_IDS).filter(n -> n != oldLeaderId).toArray();
                int newLeaderId = validator.waitForNewLeader(GROUP_ID, restMembers, oldLeaderId, oldTerm, tick(30));
                log.info("New leader elected: {}", newLeaderId);
                validator.waitForClusterConsistency(GROUP_ID, restMembers, tick(30));

                log.info("Step 7: Restarting old leader {} and waiting for cluster convergence", oldLeaderId);
                assertNotNull(cluster.startNode(oldLeaderId, tick(30)));

                log.info("Step 8: Waiting for all nodes to converge (same leader, term, members)");
                validator.waitForClusterConsistency(GROUP_ID, ALL_NODE_IDS, tick(60));

                log.info("Step 9: Gracefully stopping a follower and restarting it");
                Map<Integer, QueryStatusResp> statusMap = validator.queryNodeStatus(GROUP_ID, ALL_NODE_IDS);
                QueryStatusResp leaderStatus = statusMap.get(statusMap.values().iterator().next().leaderId);
                final int[] followerIdHolder = new int[]{-1};
                for (int nodeId : MEMBER_IDS) {
                    if (nodeId != leaderStatus.leaderId && nodeId != oldLeaderId) {
                        followerIdHolder[0] = nodeId;
                        break;
                    }
                }
                if (followerIdHolder[0] < 0) {
                    throw new RuntimeException("Could not find a follower to stop");
                }
                final int followerId = followerIdHolder[0];
                assertNotNull(cluster.restartNode(followerId, tick(30)));

                log.info("Step 10: Waiting for follower {} to rejoin and cluster to converge", followerId);
                validator.waitForClusterConsistency(GROUP_ID, ALL_NODE_IDS, tick(30));
            }
        }
        ItUtil.deleteDir(tempDirFile);
    }

    /**
     * Run DtKV functional tests with specific node IDs
     */
    private void runDtKvFunctionalTests() {
        DtKvValidator dtKvTests = null;
        try {
            String serversStr = ItUtil.formatServiceServers(ALL_NODE_IDS);
            dtKvTests = new DtKvValidator(GROUP_ID, serversStr, CLIENT_RPC_TIMEOUT, CLIENT_WATCH_HEARTBEAT_MILLIS);
            dtKvTests.start();
            dtKvTests.runAllTests(100);
            log.info("All DtKV functional tests passed successfully");
        } catch (Exception e) {
            log.error("DtKV functional tests failed", e);
            throw new RuntimeException("DtKV functional tests failed", e);
        } finally {
            if (dtKvTests != null) {
                dtKvTests.stop();
            }
        }
    }
}
