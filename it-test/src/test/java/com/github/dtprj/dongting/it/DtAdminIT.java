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
import com.github.dtprj.dongting.dist.Bootstrap;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.it.support.DtAdminProcessManager;
import com.github.dtprj.dongting.it.support.DtAdminProcessManager.AdminResult;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.test.TestDir;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.FileInputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for DtAdmin command-line tool using real CLI processes and a shared 4-node cluster.
 *
 * @author huangli
 */
public class DtAdminIT {
    private static final DtLog log = DtLogs.getLogger(DtAdminIT.class);

    private static final int GROUP_ID = 1;
    private static final int NEW_GROUP_ID = 1000;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};
    private static final int[] NEW_GROUP_NODE_IDS = {1, 2, 3};

    private static ItCluster cluster;
    private static ClusterValidator validator;
    private static File tempDir;
    private static boolean allTestsPassed;

    @BeforeAll
    static void setupCluster() throws Exception {
        tempDir = TestDir.createTestDir(DtAdminIT.class.getSimpleName());
        Path tempDirPath = tempDir.toPath();

        cluster = new ItCluster(new ConfigFileGenerator.ClusterConfigBuilder(
                ALL_NODE_IDS, ALL_NODE_IDS, tempDirPath,
                ItUtil.withSmallStorage(new GroupDefinition(GROUP_ID, DTKV, MEMBER_IDS, OBSERVER_IDS))));

        cluster.start(tick(10));

        File dtAdminServersFile = new File(tempDir, "dt-admin-servers.properties");
        Properties props = new Properties();
        props.setProperty("servers", ItUtil.formatReplicateServers(ALL_NODE_IDS));
        // Admin needs only the target group's membership, not state machine types or unrelated groups.
        props.setProperty(Bootstrap.GROUP_PREFIX + "." + GROUP_ID + ".nodeIdOfMembers", joinIds(MEMBER_IDS));
        props.setProperty(Bootstrap.GROUP_PREFIX + "." + GROUP_ID + ".nodeIdOfObservers", joinIds(OBSERVER_IDS));
        props.setProperty("group.7.nodeIdOfMembers", "invalid");
        ConfigFileGenerator.writeConfigFile(props, dtAdminServersFile);

        validator = new ClusterValidator(cluster);
        validator.initialize(ALL_NODE_IDS, GROUP_ID);
        int leaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        log.info("Cluster ready, leader is {}", leaderId);
    }

    @AfterAll
    static void cleanupCluster() throws Exception {
        if (validator != null) {
            try {
                validator.close();
            } catch (Exception e) {
                log.warn("Error closing validator", e);
            }
        }
        if (cluster != null) {
            cluster.close();
        }
        if (allTestsPassed && tempDir != null) {
            ItUtil.deleteDir(tempDir);
        }
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void testDtAdmin() throws Exception {
        testListNodesAndGroups();
        int leader = testTransferLeader();
        int[] newMembers = leader == 1 ? new int[]{1, 2} : new int[]{2, 3};
        changeGroupConfig(GROUP_ID, leader, newMembers, new int[]{});
        changeGroupConfig(GROUP_ID, leader, MEMBER_IDS, OBSERVER_IDS);
        testAbortChange();
        testAddRemoveGroup();
        testRemoveNodeThenReAdd();
        allTestsPassed = true;
    }

    private void testListNodesAndGroups() throws Exception {
        log.info("=== Running testListNodesAndGroups ===");
        int queryNodeId = ALL_NODE_IDS[0];
        AdminResult result = DtAdminProcessManager.executeAndVerify(
                tempDir, "list-nodes", "--node-id", String.valueOf(queryNodeId));
        long visibleNodes = result.stdoutLines.stream()
                .filter(line -> line.contains("Node{nodeId="))
                .count();
        assertEquals(ALL_NODE_IDS.length, visibleNodes, "CLI should list all known nodes");

        DtAdminProcessManager.executeAndVerify(
                tempDir, "query-status", "--node-id", String.valueOf(queryNodeId),
                "--group-id", String.valueOf(GROUP_ID));
        log.info("=== testListNodesAndGroups passed ===");
    }

    private int testTransferLeader() throws Exception {
        log.info("=== Running testTransferLeader ===");
        int originalLeaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        int newLeaderId = originalLeaderId == 1 ? 2 : 1;
        log.info("Transferring leader from {} to {}", originalLeaderId, newLeaderId);

        DtAdminProcessManager.executeAndVerify(
                tempDir, "transfer-leader",
                "--group-id", String.valueOf(GROUP_ID),
                "--old-leader", String.valueOf(originalLeaderId),
                "--new-leader", String.valueOf(newLeaderId));
        validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, newLeaderId, tick(60));
        log.info("=== testTransferLeader passed ===");
        return newLeaderId;
    }

    private static void changeGroupConfig(int groupId, int leader, int[] newMembers, int[] newObservers)
            throws Exception {
        QueryStatusResp status = validator.getAdminClient().queryRaftServerStatus(leader, groupId)
                .get(tick(10), TimeUnit.SECONDS);
        Set<Integer> oldMembers = status.members;
        Set<Integer> oldObservers = status.observers;
        Set<Integer> targetMembers = idSet(newMembers);
        Set<Integer> targetObservers = idSet(newObservers);

        AdminResult prepareResult = DtAdminProcessManager.executeAndVerify(
                tempDir, "prepare-change",
                "--group-id", String.valueOf(groupId),
                "--old-members", joinIds(oldMembers),
                "--old-observers", joinIds(oldObservers),
                "--new-members", joinIds(newMembers),
                "--new-observers", joinIds(newObservers));
        long prepareIndex = extractIndex(prepareResult, "Prepare index:");
        validator.waitForConfig(groupId, nodeIds(oldMembers, oldObservers), oldMembers, oldObservers,
                targetMembers, targetObservers, prepareIndex, tick(60));
        log.info("Group {} prepared change to members={}, observers={} at index {}",
                groupId, targetMembers, targetObservers, prepareIndex);

        AdminResult commitResult = DtAdminProcessManager.executeAndVerify(
                tempDir, "commit-change",
                "--group-id", String.valueOf(groupId),
                "--prepare-index", String.valueOf(prepareIndex));
        long commitIndex = extractIndex(commitResult, "Commit index:");
        validator.waitForConfig(groupId, nodeIds(newMembers, newObservers), targetMembers, targetObservers,
                Set.of(), Set.of(), commitIndex, tick(60));
        log.info("Group {} committed config change at index {}", groupId, commitIndex);
    }

    private void testAbortChange() throws Exception {
        log.info("=== Running testAbortChange ===");
        Set<Integer> oldMembers = idSet(MEMBER_IDS);
        Set<Integer> oldObservers = idSet(OBSERVER_IDS);
        int[] preparedMembers = {2, 3, 4};
        Set<Integer> preparedMemberSet = idSet(preparedMembers);

        AdminResult prepareResult = DtAdminProcessManager.executeAndVerify(
                tempDir, "prepare-change",
                "--group-id", String.valueOf(GROUP_ID),
                "--old-members", joinIds(MEMBER_IDS),
                "--old-observers", joinIds(OBSERVER_IDS),
                "--new-members", joinIds(preparedMembers),
                "--new-observers", "");
        long prepareIndex = extractIndex(prepareResult, "Prepare index:");
        validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, oldMembers, oldObservers,
                preparedMemberSet, Set.of(), prepareIndex, tick(60));

        AdminResult abortResult = DtAdminProcessManager.executeAndVerify(
                tempDir, "abort-change", "--group-id", String.valueOf(GROUP_ID));
        long abortIndex = extractIndex(abortResult, "Abort index:");
        validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, oldMembers, oldObservers,
                Set.of(), Set.of(), abortIndex, tick(60));
        log.info("=== testAbortChange passed ===");
    }

    private void testAddRemoveGroup() throws Exception {
        log.info("=== Running testAddRemoveGroup ===");
        Set<Integer> newGroupMembers = idSet(NEW_GROUP_NODE_IDS);
        for (int nodeId : NEW_GROUP_NODE_IDS) {
            DtAdminProcessManager.executeAndVerify(
                    tempDir, "add-group",
                    "--node-id", String.valueOf(nodeId),
                    "--group-id", String.valueOf(NEW_GROUP_ID),
                    "--state-machine", "dtmq",
                    "--members", joinIds(NEW_GROUP_NODE_IDS));
        }
        validator.waitForConfig(NEW_GROUP_ID, NEW_GROUP_NODE_IDS, newGroupMembers, Set.of(), tick(60));
        validator.waitForLeader(NEW_GROUP_ID, NEW_GROUP_NODE_IDS, tick(60));

        KvClient kvClient = new KvClient();
        cluster.addClient(kvClient);
        MqClient mqClient = new MqClient(new MqClientConfig(), kvClient.getRaftClient());
        cluster.addClient(mqClient);
        kvClient.start();
        mqClient.start();
        kvClient.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
        kvClient.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);
        kvClient.getRaftClient().getGroupInfoManager().addOrUpdateGroup(NEW_GROUP_ID, NEW_GROUP_NODE_IDS);

        byte[] header = {1, 2};
        byte[] body = {3, 4, 5};
        mqClient.send(NEW_GROUP_ID, new DtMsg(1, header, body));
        MqPullResp resp = mqClient.pull(NEW_GROUP_ID, 1, 0, 10, 1024, tick(2000));
        assertEquals(1, resp.count);
        assertEquals(0, resp.fromSeq);
        assertEquals(0, resp.maxSeq);
        assertFalse(resp.truncated);
        assertEquals(1, resp.records.get(0).queueId);
        assertEquals(0, resp.records.get(0).seq);
        assertArrayEquals(header, resp.records.get(0).header);
        assertArrayEquals(body, resp.records.get(0).body);

        int kvLeaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        int mqLeaderId = validator.waitForLeader(NEW_GROUP_ID, NEW_GROUP_NODE_IDS, tick(60));
        int restartNodeId = -1;
        for (int nodeId : NEW_GROUP_NODE_IDS) {
            if (nodeId != kvLeaderId && nodeId != mqLeaderId) {
                restartNodeId = nodeId;
                break;
            }
        }
        assertTrue(restartNodeId > 0, "No replica is a follower of both KV and MQ groups");
        ProcessConfig config = cluster.getConfig(restartNodeId);
        DtAdminProcessManager.executeAndVerify(
                tempDir, "sync-config", "--node-id", String.valueOf(config.nodeId));
        Properties props = new Properties();
        try (FileInputStream in = new FileInputStream(config.serversFile)) {
            props.load(in);
        }
        assertEquals("dtkv", props.getProperty("group." + GROUP_ID + ".stateMachine"));
        assertEquals("dtmq", props.getProperty("group." + NEW_GROUP_ID + ".stateMachine"));
        assertEquals(joinIds(MEMBER_IDS), props.getProperty("group." + GROUP_ID + ".nodeIdOfMembers"));
        assertEquals(joinIds(OBSERVER_IDS), props.getProperty("group." + GROUP_ID + ".nodeIdOfObservers"));
        assertEquals(joinIds(NEW_GROUP_NODE_IDS), props.getProperty("group." + NEW_GROUP_ID + ".nodeIdOfMembers"));

        log.info("Restarting node {} (KV leader {}, MQ leader {}) from the synced config file",
                config.nodeId, kvLeaderId, mqLeaderId);
        assertNotNull(cluster.restartNode(config.nodeId, tick(30)));
        validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, idSet(MEMBER_IDS), idSet(OBSERVER_IDS), tick(60));
        validator.waitForConfig(NEW_GROUP_ID, NEW_GROUP_NODE_IDS, newGroupMembers, Set.of(), tick(60));
        int kvLeaderAfterRestart = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        int mqLeaderAfterRestart = validator.waitForLeader(NEW_GROUP_ID, NEW_GROUP_NODE_IDS, tick(60));
        log.info("After restart: KV leader {}, MQ leader {}", kvLeaderAfterRestart, mqLeaderAfterRestart);

        byte[] header2 = {6, 7};
        byte[] body2 = {8, 9, 10};
        mqClient.send(NEW_GROUP_ID, new DtMsg(1, header2, body2));
        MqPullResp resp2 = mqClient.pull(NEW_GROUP_ID, 1, 1, 10, 1024, tick(2000));
        assertEquals(1, resp2.count);
        assertEquals(1, resp2.fromSeq);
        assertEquals(1, resp2.maxSeq);
        assertFalse(resp2.truncated);
        assertEquals(1, resp2.records.get(0).queueId);
        assertEquals(1, resp2.records.get(0).seq);
        assertArrayEquals(header2, resp2.records.get(0).header);
        assertArrayEquals(body2, resp2.records.get(0).body);
        byte[] restartedKvKey = {9, 8, 7};
        byte[] restartedKvValue = {6, 5, 4};
        kvClient.put(GROUP_ID, restartedKvKey, restartedKvValue);
        assertArrayEquals(restartedKvValue, kvClient.get(GROUP_ID, restartedKvKey).data);

        for (int nodeId : NEW_GROUP_NODE_IDS) {
            DtAdminProcessManager.executeAndVerify(
                    tempDir, "remove-group",
                    "--node-id", String.valueOf(nodeId),
                    "--group-id", String.valueOf(NEW_GROUP_ID));
        }
        for (int nodeId : NEW_GROUP_NODE_IDS) {
            WaitUtil.waitUtil(() -> {
                try {
                    int[] groupIds = validator.getAdminClient().serverListGroups(nodeId)
                            .get(tick(10), TimeUnit.SECONDS);
                    return groupIds.length == 1 && GROUP_ID == groupIds[0];
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }, tick(10_000));
        }

        validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        byte[] kvKey = {7, 7, 7};
        byte[] kvValue = {8, 8, 8};
        kvClient.put(GROUP_ID, kvKey, kvValue);
        assertArrayEquals(kvValue, kvClient.get(GROUP_ID, kvKey).data);
        mqClient.stop(new DtTime(tick(5), TimeUnit.SECONDS));
        kvClient.stop(new DtTime(tick(5), TimeUnit.SECONDS));
        log.info("=== testAddRemoveGroup passed ===");
    }

    private void testRemoveNodeThenReAdd() throws Exception {
        log.info("=== Running testRemoveNodeThenReAdd ===");
        int leader = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        int[] newMembers;
        int[] nodeIdToRemove;
        if (leader == 1) {
            newMembers = new int[]{1, 2};
            nodeIdToRemove = new int[]{3, 4};
        } else {
            newMembers = new int[]{2, 3};
            nodeIdToRemove = new int[]{1, 4};
        }
        changeGroupConfig(GROUP_ID, leader, newMembers, new int[]{});

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int nodeId : nodeIdToRemove) {
            futures.add(validator.getAdminClient().serverRemoveGroup(nodeId, GROUP_ID,
                    new DtTime(tick(10), TimeUnit.SECONDS)));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(tick(10), TimeUnit.SECONDS);
        for (int nodeId : newMembers) {
            for (int rid : nodeIdToRemove) {
                DtAdminProcessManager.executeAndVerify(
                        tempDir, "remove-node",
                        "--node-id", String.valueOf(nodeId),
                        "--remove-node-id", String.valueOf(rid));
            }
        }

        futures.clear();
        for (int nodeId : nodeIdToRemove) {
            futures.add(validator.getAdminClient().serverAddGroup(nodeId, GROUP_ID,
                    joinIds(newMembers), "", "dtkv", new DtTime(tick(10), TimeUnit.SECONDS)));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(tick(10), TimeUnit.SECONDS);

        for (int nodeId : newMembers) {
            for (int rid : nodeIdToRemove) {
                DtAdminProcessManager.executeAndVerify(
                        tempDir, "add-node",
                        "--node-id", String.valueOf(nodeId),
                        "--add-node-id", String.valueOf(rid),
                        "--group-id", String.valueOf(GROUP_ID),
                        "--host", "127.0.0.1",
                        "--port", String.valueOf(ItUtil.replicatePort(rid)));
            }
        }

        changeGroupConfig(GROUP_ID, leader, ALL_NODE_IDS, new int[]{});
        validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(60));
        log.info("=== testRemoveNodeThenReAdd passed ===");
    }

    private static long extractIndex(AdminResult result, String label) {
        for (String line : result.stdoutLines) {
            int pos = line.indexOf(label);
            if (pos >= 0) {
                return Long.parseLong(line.substring(pos + label.length()).trim());
            }
        }
        throw new AssertionError("Missing '" + label + "' in output: " + result.stdoutLines);
    }

    private static Set<Integer> idSet(int[] ids) {
        return IntStream.of(ids).boxed().collect(Collectors.toSet());
    }

    private static String joinIds(int[] ids) {
        return IntStream.of(ids).sorted().mapToObj(String::valueOf).collect(Collectors.joining(","));
    }

    private static String joinIds(Collection<Integer> ids) {
        return ids.stream().sorted().map(String::valueOf).collect(Collectors.joining(","));
    }

    private static int[] nodeIds(Set<Integer> members, Set<Integer> observers) {
        return Stream.concat(members.stream(), observers.stream()).mapToInt(Integer::intValue).toArray();
    }

    private static int[] nodeIds(int[] members, int[] observers) {
        return IntStream.concat(IntStream.of(members), IntStream.of(observers)).toArray();
    }
}
