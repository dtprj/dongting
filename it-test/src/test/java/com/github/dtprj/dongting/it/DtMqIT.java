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

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.it.support.MqTestHelper;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClientConfig;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTMQ;
import static com.github.dtprj.dongting.it.support.MqTestHelper.data;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQ replication, failover and replica read integration tests.
 *
 * @author huangli
 */
public class DtMqIT {
    private static final DtLog log = DtLogs.getLogger(DtMqIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};
    private static final long[] DATA_QUEUES = {1, 5, 9};
    private static final long EMPTY_QUEUE = 20;
    private static final long TIMEOUT_QUEUE = 21;
    private static final long LONG_POLL_QUEUE = 22;
    private static final int PAGE_LIMIT = 2;
    private static final int BYTES_LIMIT = 4096;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void testMqReplicationAndFailover() throws Exception {
        File dirFile = TestDir.createTestDir(DtMqIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        MqTestHelper model = new MqTestHelper(GROUP_ID, PAGE_LIMIT, BYTES_LIMIT);

        try (ItCluster cluster = new ItCluster(dir, ALL_NODE_IDS, ALL_NODE_IDS,
                ItUtil.withSmallStorage(new GroupDefinition(GROUP_ID, DTMQ, MEMBER_IDS, OBSERVER_IDS))
                        .override("mqIdxItemsPerFile", 128));
             ClusterValidator validator = new ClusterValidator(cluster)) {
            cluster.start(tick(10));
            validator.initialize(ALL_NODE_IDS, GROUP_ID);
            validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, Set.of(1, 2, 3), Set.of(4), tick(30));
            int leaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(30));
            log.info("MQ leader elected: {}", leaderId);

            MqClient client = new MqClient();
            cluster.addClient(client);
            client.start();
            client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);
            refreshLeader(client, leaderId);

            log.info("Step 1: empty queue and long-poll timeout");
            MqPullResp empty = client.pull(GROUP_ID, EMPTY_QUEUE, 0, PAGE_LIMIT, BYTES_LIMIT, 0);
            model.verifyPage(empty, EMPTY_QUEUE, 0);
            long waitMillis = tick(300);
            long startNanos = System.nanoTime();
            MqPullResp timeout = client.pull(GROUP_ID, TIMEOUT_QUEUE, 0, PAGE_LIMIT, BYTES_LIMIT, waitMillis);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            model.verifyPage(timeout, TIMEOUT_QUEUE, 0);
            assertTrue(elapsedMillis >= waitMillis, "long poll returned too early: elapsed="
                    + elapsedMillis + ", wait=" + waitMillis);

            log.info("Step 2: long poll receives a message written to the target queue");
            byte[] longPollHeader = {5, -1, 9};
            byte[] longPollBody = data(33, 100);
            CallbackFuture<MqPullResp> longPollFuture = new CallbackFuture<>();
            client.pull(GROUP_ID, LONG_POLL_QUEUE, 0, 1, BYTES_LIMIT, tick(10_000), longPollFuture);
            model.sendSync(client, LONG_POLL_QUEUE, longPollHeader, longPollBody);
            MqPullResp longPollResp = longPollFuture.get(tick(15_000), TimeUnit.MILLISECONDS);
            model.verifyPage(longPollResp, LONG_POLL_QUEUE, 0);

            log.info("Step 3: sending batch A");
            sendBatchA(client, model);
            long checkpointA = leaderStatus(validator, leaderId).commitIndex;
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpointA, tick(30));

            log.info("Step 4: leader read and directed replica reads for batch A");
            model.readAllQueues(client);
            for (int nodeId : ALL_NODE_IDS) {
                if (nodeId != leaderId) {
                    readFromReplica(nodeId, model);
                }
            }

            log.info("Step 5: force kill MQ leader {} and wait for new leader", leaderId);
            int oldLeaderId = leaderId;
            int oldTerm = leaderStatus(validator, oldLeaderId).term;
            cluster.forceStopNode(oldLeaderId);
            int[] onlineNodes = IntStream.of(ALL_NODE_IDS).filter(n -> n != oldLeaderId).toArray();
            int newLeaderId = validator.waitForNewLeader(GROUP_ID, onlineNodes, oldLeaderId, oldTerm, tick(30));
            log.info("New MQ leader: {}", newLeaderId);

            log.info("Step 6: original client reads A after leader change");
            model.readAllQueues(client);
            GroupInfo group = client.getRaftClient().getGroupInfoManager().getGroup(GROUP_ID);
            assertNotNull(group, "No group info after leader change");
            assertNotNull(group.leader, "Client did not rediscover the leader");
            assertEquals(newLeaderId, group.leader.nodeId, "Client did not route to the new leader");

            log.info("Step 7: write B while old leader is offline");
            sendBatchB(client, model);
            long checkpointB = leaderStatus(validator, newLeaderId).commitIndex;
            validator.waitForApplied(GROUP_ID, onlineNodes, checkpointB, tick(30));

            log.info("Step 8: restart old leader {} and wait for catch-up", oldLeaderId);
            assertNotNull(cluster.startNode(oldLeaderId, tick(30)));
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpointB, tick(30));

            log.info("Step 9: read A and B from the recovered node");
            readFromReplica(oldLeaderId, model);

            log.info("Step 10: transfer leader to recovered node {}", oldLeaderId);
            int currentLeader = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(20));
            validator.getAdminClient().transferLeader(GROUP_ID, currentLeader, oldLeaderId,
                    new DtTime(tick(20), TimeUnit.SECONDS)).get(tick(30), TimeUnit.SECONDS);
            validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, oldLeaderId, tick(20));

            log.info("Step 11: original client writes C after leader transfer");
            refreshLeader(client, oldLeaderId);
            sendBatchC(client, model);
            long checkpointC = leaderStatus(validator, oldLeaderId).commitIndex;
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpointC, tick(30));

            log.info("Step 12: read all queues from the recovered leader");
            model.readAllQueues(client);
        }
        ItUtil.deleteDir(dirFile);
    }

    private static QueryStatusResp leaderStatus(ClusterValidator validator, int nodeId) {
        QueryStatusResp status = validator.queryNodeStatus(GROUP_ID, new int[]{nodeId}).get(nodeId);
        assertNotNull(status, "No status for node " + nodeId);
        return status;
    }

    private static void refreshLeader(MqClient client, int expectedLeaderId) throws Exception {
        GroupInfo group = client.getRaftClient().getGroupInfoManager().fetchLeader(GROUP_ID)
                .get(tick(10), TimeUnit.SECONDS);
        assertNotNull(group.leader, "Leader not found");
        assertEquals(expectedLeaderId, group.leader.nodeId);
    }

    private static void sendBatchA(MqClient client, MqTestHelper model) throws Exception {
        model.sendSync(client, DATA_QUEUES[0], null, data(1, 1));
        model.sendSync(client, DATA_QUEUES[1], new byte[]{7, -1}, data(1024, 2));
        model.sendSync(client, DATA_QUEUES[2], null, data(200_000, 3));
        sendAsync(client, model, DATA_QUEUES[0], new byte[]{1, 2, 3}, data(2_000_000, 4));
        model.sendSync(client, DATA_QUEUES[1], new byte[]{0}, data(64, 5));
        model.sendSync(client, DATA_QUEUES[2], new byte[]{9, 8}, data(50_000, 6));
    }

    private static void sendBatchB(MqClient client, MqTestHelper model) {
        model.sendSync(client, DATA_QUEUES[0], null, data(500, 7));
        model.sendSync(client, DATA_QUEUES[2], new byte[]{3}, data(1500, 8));
        model.sendSync(client, DATA_QUEUES[1], new byte[]{4, 5}, data(300_000, 9));
    }

    private static void sendBatchC(MqClient client, MqTestHelper model) {
        model.sendSync(client, DATA_QUEUES[1], null, data(8, 10));
        model.sendSync(client, DATA_QUEUES[0], new byte[]{6}, data(40_000, 11));
        model.sendSync(client, DATA_QUEUES[2], new byte[]{7}, data(20, 12));
    }

    private static void sendAsync(MqClient client, MqTestHelper model, long queueId,
                                  byte[] header, byte[] body) throws Exception {
        CallbackFuture<Void> callback = new CallbackFuture<>();
        client.send(GROUP_ID, new DtMsg(queueId, header, body), callback);
        callback.get(tick(10), TimeUnit.SECONDS);
        model.add(queueId, header, body);
    }

    private static void readFromReplica(int nodeId, MqTestHelper model) throws Exception {
        MqClientConfig config = new MqClientConfig();
        config.leaderOnly = false;
        MqClient client = new MqClient(config, new RaftClientConfig(), new NioClientConfig("MqReplica-" + nodeId));
        try {
            client.start();
            client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(new int[]{nodeId}));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, new int[]{nodeId});
            model.readAllQueues(client);
            GroupInfo group = client.getRaftClient().getGroupInfoManager().getGroup(GROUP_ID);
            assertNotNull(group, "No group info for replica read");
            assertEquals(1, group.serverCount());
            assertEquals(nodeId, group.serverAt(0).nodeId);
            assertNotNull(group.readServer, "No read server selected for node " + nodeId);
            assertEquals(nodeId, group.readServer.nodeId, "Replica read fell back to another node");
        } finally {
            client.stop(new DtTime(tick(5), TimeUnit.SECONDS));
        }
    }

}
