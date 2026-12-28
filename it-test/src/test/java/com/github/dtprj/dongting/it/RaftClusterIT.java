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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.StopResult;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * KV failover and recovery with production default election, heartbeat and RPC settings.
 *
 * @author huangli
 */
public class RaftClusterIT {
    private static final DtLog log = DtLogs.getLogger(RaftClusterIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};
    private static final int OBSERVER_ID = 4;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void testFailoverAndRecovery() throws Exception {
        File dirFile = TestDir.createTestDir(RaftClusterIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        try (ItCluster cluster = new ItCluster(dir, ALL_NODE_IDS, ALL_NODE_IDS,
                new GroupDefinition(GROUP_ID, DTKV, MEMBER_IDS, OBSERVER_IDS));
             ClusterValidator validator = new ClusterValidator(cluster)) {
            long startNanos = System.nanoTime();
            cluster.start(tick(10));
            validator.initialize(ALL_NODE_IDS, GROUP_ID);
            validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, Set.of(1, 2, 3), Set.of(4), tick(30));
            int leaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(30));
            log.info("Initial leader {} elected, {} ms since cluster start", leaderId, elapsedMillis(startNanos));

            KvClient client = cluster.addClient(new KvClient());
            client.start();
            client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);

            log.info("Step 1: write A and wait for replication");
            client.put(GROUP_ID, bytes("keyA"), bytes("valueA"));
            assertValue(client, "keyA", "valueA");
            long checkpointA = waitApplied(validator, ALL_NODE_IDS, leaderId);

            log.info("Step 2: force kill leader {} and wait for a new leader", leaderId);
            int oldLeaderId = leaderId;
            int oldTerm = nodeStatus(validator, oldLeaderId).term;
            cluster.forceStopNode(oldLeaderId);
            int[] onlineNodes = IntStream.of(ALL_NODE_IDS).filter(n -> n != oldLeaderId).toArray();
            long killNanos = System.nanoTime();
            int newLeaderId = validator.waitForNewLeader(GROUP_ID, onlineNodes, oldLeaderId, oldTerm, tick(30));
            log.info("New leader {} elected, {} ms after force kill", newLeaderId, elapsedMillis(killNanos));

            log.info("Step 3: original client reads A after failover");
            assertValue(client, "keyA", "valueA");
            assertCachedLeader(client, newLeaderId);

            log.info("Step 4: original client writes B while old leader {} is offline", oldLeaderId);
            client.put(GROUP_ID, bytes("keyB"), bytes("valueB"));
            assertValue(client, "keyB", "valueB");
            long checkpointB = waitApplied(validator, onlineNodes, newLeaderId);

            log.info("Step 5: restart old leader {} and wait for catch-up", oldLeaderId);
            assertNotNull(cluster.startNode(oldLeaderId, tick(30)));
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpointB, tick(30));
            validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, newLeaderId, tick(30));
            QueryStatusResp recovered = nodeStatus(validator, oldLeaderId);
            assertEquals(RaftRole.follower.code, recovered.role);
            assertEquals(newLeaderId, recovered.leaderId);
            assertTrue(recovered.lastApplied >= checkpointB);

            log.info("Step 6: transfer leader to recovered node {} and verify A/B", oldLeaderId);
            validator.getAdminClient().transferLeader(GROUP_ID, newLeaderId, oldLeaderId,
                    new DtTime(tick(20), TimeUnit.SECONDS)).get(tick(30), TimeUnit.SECONDS);
            validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, oldLeaderId, tick(30));
            assertValue(client, "keyA", "valueA");
            assertValue(client, "keyB", "valueB");
            assertCachedLeader(client, oldLeaderId);

            log.info("Step 7: original client writes C and waits for replication");
            client.put(GROUP_ID, bytes("keyC"), bytes("valueC"));
            assertValue(client, "keyC", "valueC");
            long checkpointC = waitApplied(validator, ALL_NODE_IDS, oldLeaderId);

            log.info("Step 8: graceful follower stop/restart and catch-up");
            int followerId = IntStream.of(MEMBER_IDS).filter(id -> id != oldLeaderId).findFirst().orElseThrow();
            QueryStatusResp followerBefore = nodeStatus(validator, followerId);
            assertEquals(RaftRole.follower.code, followerBefore.role);
            assertEquals(oldLeaderId, followerBefore.leaderId);
            assertEquals(StopResult.GRACEFUL, cluster.stopNode(followerId, tick(30)));
            int[] onlineWithoutFollower = IntStream.of(ALL_NODE_IDS).filter(n -> n != followerId).toArray();
            validator.waitForLeader(GROUP_ID, onlineWithoutFollower, oldLeaderId, tick(30));
            client.put(GROUP_ID, bytes("keyD"), bytes("valueD"));
            assertValue(client, "keyD", "valueD");
            long checkpointD = waitApplied(validator, onlineNodesWithoutFollower(followerId), oldLeaderId);
            assertNotNull(cluster.startNode(followerId, tick(30)));
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpointD, tick(30));
            validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, oldLeaderId, tick(30));
            QueryStatusResp followerAfter = nodeStatus(validator, followerId);
            assertEquals(RaftRole.follower.code, followerAfter.role);
            assertEquals(oldLeaderId, followerAfter.leaderId);
            assertTrue(followerAfter.lastApplied >= checkpointD);
            assertValue(client, "keyD", "valueD");

            log.info("Step 9: write E and verify observer {} catch-up", OBSERVER_ID);
            client.put(GROUP_ID, bytes("keyE"), bytes("valueE"));
            assertValue(client, "keyE", "valueE");
            long checkpointE = waitApplied(validator, ALL_NODE_IDS, oldLeaderId);
            QueryStatusResp observer = nodeStatus(validator, OBSERVER_ID);
            assertEquals(RaftRole.observer.code, observer.role);
            assertTrue(observer.observers.contains(OBSERVER_ID));
            assertFalse(observer.members.contains(OBSERVER_ID));
            assertEquals(oldLeaderId, observer.leaderId);
            assertTrue(observer.lastApplied >= checkpointE);
            assertValue(client, "keyE", "valueE");

            log.info("Checkpoints: A={}, B={}, C={}, D={}, E={}", checkpointA, checkpointB,
                    checkpointC, checkpointD, checkpointE);
        }
        ItUtil.deleteDir(dirFile);
    }

    private static int[] onlineNodesWithoutFollower(int followerId) {
        return IntStream.of(ALL_NODE_IDS).filter(n -> n != followerId).toArray();
    }

    private static long waitApplied(ClusterValidator validator, int[] nodeIds, int leaderId) throws Exception {
        QueryStatusResp status = nodeStatus(validator, leaderId);
        validator.waitForApplied(GROUP_ID, nodeIds, status.commitIndex, tick(30));
        return status.commitIndex;
    }

    private static QueryStatusResp nodeStatus(ClusterValidator validator, int nodeId) {
        QueryStatusResp status = validator.queryNodeStatus(GROUP_ID, new int[]{nodeId}).get(nodeId);
        assertNotNull(status, "No status for node " + nodeId);
        return status;
    }

    private static void assertValue(KvClient client, String key, String expectedValue) {
        KvNode node = client.get(GROUP_ID, bytes(key));
        assertNotNull(node, "Missing key " + key);
        assertArrayEquals(bytes(expectedValue), node.data);
    }

    private static void assertCachedLeader(KvClient client, int expectedLeaderId) {
        GroupInfo group = client.getRaftClient().getGroupInfoManager().getGroup(GROUP_ID);
        assertNotNull(group, "No group info");
        assertNotNull(group.leader, "Client did not rediscover the leader");
        assertEquals(expectedLeaderId, group.leader.nodeId);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }
}
