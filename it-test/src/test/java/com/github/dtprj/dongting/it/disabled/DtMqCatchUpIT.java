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
package com.github.dtprj.dongting.it.disabled;

import com.github.dtprj.dongting.common.DtTime;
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
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTMQ;
import static com.github.dtprj.dongting.it.support.MqTestHelper.data;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Manual test: catch up an empty observer while the leader still has the first log,
 * catch up an empty observer after the leader has truncated the first log, pull a truncated seq,
 * and cover disk reads followed by cache hits in replication, mq idx and consumer catch-up.
 *
 * @author huangli
 */
@ManualIT
public class DtMqCatchUpIT {
    private static final DtLog log = DtLogs.getLogger(DtMqCatchUpIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4, 5};
    private static final int OBSERVER1_ID = 4;
    private static final int OBSERVER2_ID = 5;
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4, 5};
    private static final long QUEUE = 1;
    private static final int PAGE_LIMIT = 2;
    private static final int BYTES_LIMIT = 4096;
    private static final int SNAPSHOT_SECONDS = 1;
    private static final int LOG_RETENTION_SECONDS = 10;
    private static final int LOG_MARK_INTERVAL_SECONDS = 1;
    private static final int LOG_DELETE_INTERVAL_SECONDS = 1;
    private static final int LOG_FILE_SIZE = 1024 * 1024;
    private static final int TAIL_CACHE_TASKS = 8;
    private static final int TAIL_CACHE_TRIGGER_BATCH = 16;
    private static final int MAX_TAIL_CACHE_ENTRIES = TAIL_CACHE_TASKS + TAIL_CACHE_TRIGGER_BATCH;
    private static final int MQ_IDX_ITEMS_PER_FILE = 128;
    private static final int MQ_IDX_EVICT_MESSAGES = MQ_IDX_ITEMS_PER_FILE * 2 + 1;
    private static final int LARGE_MSG_COUNT = 4;
    private static final int LARGE_BODY_SIZE = 300 * 1024;

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testCatchUpAndTruncatedPull() throws Exception {
        File dirFile = TestDir.createTestDir(DtMqCatchUpIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        MqTestHelper model = new MqTestHelper(GROUP_ID, PAGE_LIMIT, BYTES_LIMIT);
        GroupDefinition group = ItUtil.withSmallStorage(
                        new GroupDefinition(GROUP_ID, DTMQ, MEMBER_IDS, OBSERVER_IDS))
                .override("mqIdxItemsPerFile", MQ_IDX_ITEMS_PER_FILE)
                .override("logFileSize", LOG_FILE_SIZE)
                .override("saveSnapshotSeconds", SNAPSHOT_SECONDS)
                .override("logRetentionSeconds", LOG_RETENTION_SECONDS)
                .override("autoDeleteLogMarkIntervalSeconds", LOG_MARK_INTERVAL_SECONDS)
                .override("autoDeleteLogDeleteIntervalSeconds", LOG_DELETE_INTERVAL_SECONDS)
                .override("autoDeleteLogDelaySeconds", 0)
                .override("maxCacheTasks", TAIL_CACHE_TASKS)
                .override("mqIdxCacheBlocks", 1);

        try (ItCluster cluster = new ItCluster(dir, ALL_NODE_IDS, ALL_NODE_IDS, group);
             ClusterValidator validator = new ClusterValidator(cluster)) {
            for (int nodeId : MEMBER_IDS) {
                cluster.startNode(nodeId, tick(10));
            }
            validator.initialize(ALL_NODE_IDS, GROUP_ID);
            validator.waitForConfig(GROUP_ID, MEMBER_IDS, Set.of(1, 2, 3), Set.of(OBSERVER1_ID, OBSERVER2_ID),
                    tick(30));
            int leaderId = validator.waitForLeader(GROUP_ID, MEMBER_IDS, tick(30));

            MqClient client = new MqClient();
            cluster.addClient(client);
            client.start();
            client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);
            refreshLeader(client, leaderId);

            int messageCount = 0;
            // more than one 1MB log file, so the first log file can be deleted
            for (int i = 0; i < LARGE_MSG_COUNT; i++) {
                model.sendSync(client, QUEUE, null, data(LARGE_BODY_SIZE, i));
                messageCount++;
            }
            long checkpointA = commitIndex(validator, leaderId);
            validator.waitForApplied(GROUP_ID, MEMBER_IDS, checkpointA, tick(30));

            // transfer leader, so its nextIndex for the empty observers is not 1
            int newLeaderId = leaderId == MEMBER_IDS[0] ? MEMBER_IDS[1] : MEMBER_IDS[0];
            validator.getAdminClient().transferLeader(GROUP_ID, leaderId, newLeaderId,
                    new DtTime(tick(20), TimeUnit.SECONDS)).get(tick(30), TimeUnit.SECONDS);
            validator.waitForLeader(GROUP_ID, MEMBER_IDS, newLeaderId, tick(20));
            refreshLeader(client, newLeaderId);
            leaderId = newLeaderId;

            File leaderGroupDir = groupDir(cluster, leaderId);
            File leaderSnapshotDir = new File(leaderGroupDir, "snapshot");
            File leaderStatusFile = new File(leaderGroupDir, "raft.status");

            log.info("Step 1 (catchup1): leader still has the first log");
            TreeSet<Long> snapshots;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(tick(30));
            while (true) {
                snapshots = snapshotIndexes(leaderSnapshotDir, 1);
                if (snapshots.size() >= 2) {
                    break;
                }
                if (System.nanoTime() - deadline > 0) {
                    throw new AssertionError("snapshot not saved in time: " + snapshots);
                }
                model.sendSync(client, QUEUE, null, data(64, 1000 + messageCount));
                messageCount++;
                Thread.sleep(tick(100));
            }
            long catchUp1Snapshot = snapshots.first();
            assertEquals(1, waitForFirstValidIndex(leaderStatusFile, 1, tick(5_000)),
                    "leader should keep the first log for catchup1");
            long checkpoint1 = commitIndex(validator, leaderId);
            log.info("catchup1 snapshot={}, messages={}, leader firstLog={}", catchUp1Snapshot, messageCount,
                    readFirstValidIndex(leaderStatusFile));

            cluster.startNode(OBSERVER1_ID, tick(10));
            validator.waitForApplied(GROUP_ID, new int[]{OBSERVER1_ID}, checkpoint1, tick(30));
            assertEquals(1, waitForFirstValidIndex(leaderStatusFile, 1, tick(5_000)),
                    "leader should keep the first log until catchup1 finishes");
            File observerStatusFile = new File(groupDir(cluster, OBSERVER1_ID), "raft.status");
            WaitUtil.waitUtil(catchUp1Snapshot + 1, () -> readFirstValidIndex(observerStatusFile), tick(10_000));
            MqClient observerClient = openReplicaClient(cluster, OBSERVER1_ID);
            MqPullResp end1 = observerClient.pull(GROUP_ID, QUEUE, messageCount, PAGE_LIMIT, BYTES_LIMIT, 0);
            model.verifyPage(end1, QUEUE, messageCount);

            log.info("Step 2 (catchup2): wait for the leader to delete the first log file");
            long firstValid = waitForFirstValidIndex(leaderStatusFile, 3, tick(30_000));
            log.info("leader {} firstValidIndex={}", leaderId, firstValid);
            // two full mq idx blocks: the old block is flushed and evicted, the next one stays cached
            while (messageCount < MQ_IDX_EVICT_MESSAGES) {
                model.sendSync(client, QUEUE, null, data(64, 2000 + messageCount));
                messageCount++;
            }
            long checkpointB = commitIndex(validator, leaderId);
            validator.waitForApplied(GROUP_ID, MEMBER_IDS, checkpointB, tick(30));
            // 16 consecutive appends hit an index multiple of 16 and trigger tail cache cleanup
            for (int i = 0; i < TAIL_CACHE_TRIGGER_BATCH; i++) {
                model.sendSync(client, QUEUE, null, data(64, 3000 + i));
                messageCount++;
            }
            long checkpoint2 = commitIndex(validator, leaderId);
            validator.waitForApplied(GROUP_ID, MEMBER_IDS, checkpoint2, tick(30));
            firstValid = waitForFirstValidIndex(leaderStatusFile, firstValid, tick(5_000));
            long catchUp2Snapshot = waitForOldestSnapshot(leaderSnapshotDir, firstValid, tick(10_000));
            long leaderLastLogIndex = lastLogIndex(validator, leaderId);
            assertTrue(leaderLastLogIndex - catchUp2Snapshot > MAX_TAIL_CACHE_ENTRIES,
                    "catchup2 should load old logs from disk before hitting the tail cache");
            log.info("catchup2 snapshot={}, firstValidIndex={}, messages={}", catchUp2Snapshot, firstValid,
                    messageCount);

            cluster.startNode(OBSERVER2_ID, tick(10));
            validator.waitForApplied(GROUP_ID, new int[]{OBSERVER2_ID}, checkpoint2, tick(30));
            File observer2StatusFile = new File(groupDir(cluster, OBSERVER2_ID), "raft.status");
            WaitUtil.waitUtil(catchUp2Snapshot + 1, () -> readFirstValidIndex(observer2StatusFile), tick(10_000));
            MqClient observer2Client = openReplicaClient(cluster, OBSERVER2_ID);
            MqPullResp end2 = observer2Client.pull(GROUP_ID, QUEUE, messageCount, PAGE_LIMIT, BYTES_LIMIT, 0);
            model.verifyPage(end2, QUEUE, messageCount);

            log.info("Step 3: pull a truncated seq");
            long leaderFirstValid = waitForFirstValidIndex(leaderStatusFile, firstValid, tick(5_000));
            assertTrue(leaderFirstValid > 2, "leader should not have the first log");
            MqPullResp truncated = client.pull(GROUP_ID, QUEUE, 1, PAGE_LIMIT, BYTES_LIMIT, 0);
            assertTrue(truncated.truncated, "should be truncated");
            assertEquals(0, truncated.count);
            assertEquals(messageCount - 1L, truncated.maxSeq);
            long earliestSeq = truncated.fromSeq;
            assertTrue(earliestSeq > 1 && earliestSeq < messageCount,
                    "first available seq should be in the middle: " + earliestSeq);
            assertTrue(earliestSeq < MQ_IDX_ITEMS_PER_FILE,
                    "consumer should start in the evicted mq idx block: " + earliestSeq);
            MqPullResp truncatedAgain = client.pull(GROUP_ID, QUEUE, earliestSeq - 1,
                    PAGE_LIMIT, BYTES_LIMIT, 0);
            assertTrue(truncatedAgain.truncated);
            assertEquals(earliestSeq, truncatedAgain.fromSeq, "server should return the first available seq");
            // read to the end: the evicted mq idx block and old log records come from disk,
            // then the cached mq idx block and tail cache are used
            long cursor = earliestSeq;
            int pages = 0;
            while (cursor < messageCount) {
                MqPullResp page = client.pull(GROUP_ID, QUEUE, cursor, PAGE_LIMIT, BYTES_LIMIT, 0);
                assertFalse(page.truncated);
                assertTrue(page.count > 0, "empty page before the end of the queue");
                model.verifyPage(page, QUEUE, cursor);
                cursor += page.count;
                pages++;
            }
            assertEquals(messageCount, cursor);
            log.info("consumer catch-up: {} pages from seq {}", pages, earliestSeq);
            log.info("truncated pull: requested=1, earliest={}, maxSeq={}", earliestSeq, truncated.maxSeq);
        }
        ItUtil.deleteDir(dirFile);
    }

    private static MqClient openReplicaClient(ItCluster cluster, int nodeId) {
        MqClientConfig config = new MqClientConfig();
        config.leaderOnly = false;
        MqClient client = new MqClient(config, new RaftClientConfig(), new NioClientConfig("MqReplica-" + nodeId));
        cluster.addClient(client);
        client.start();
        client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(new int[]{nodeId}));
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, new int[]{nodeId});
        return client;
    }

    private static void refreshLeader(MqClient client, int expectedLeaderId) throws Exception {
        GroupInfo group = client.getRaftClient().getGroupInfoManager().fetchLeader(GROUP_ID)
                .get(tick(10), TimeUnit.SECONDS);
        assertNotNull(group.leader, "Leader not found");
        assertEquals(expectedLeaderId, group.leader.nodeId);
    }

    private static long commitIndex(ClusterValidator validator, int nodeId) {
        return nodeStatus(validator, nodeId).commitIndex;
    }

    private static long lastLogIndex(ClusterValidator validator, int nodeId) {
        return nodeStatus(validator, nodeId).lastLogIndex;
    }

    private static QueryStatusResp nodeStatus(ClusterValidator validator, int nodeId) {
        QueryStatusResp status = validator.queryNodeStatus(GROUP_ID, new int[]{nodeId}).get(nodeId);
        assertNotNull(status, "No status for node " + nodeId);
        return status;
    }

    private static File groupDir(ItCluster cluster, int nodeId) {
        return new File(new File(cluster.getConfig(nodeId).nodeDir, "data"), String.valueOf(GROUP_ID));
    }

    private static long waitForFirstValidIndex(File statusFile, long min, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            long value = readFirstValidIndex(statusFile);
            if (value >= min) {
                return value;
            }
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("firstValidIndex=" + value + ", expected at least " + min);
            }
            Thread.sleep(tick(100));
        }
    }

    private static long waitForOldestSnapshot(File snapshotDir, long minIndex, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            TreeSet<Long> indexes = snapshotIndexes(snapshotDir, minIndex);
            if (!indexes.isEmpty()) {
                return indexes.first();
            }
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("no snapshot, minIndex=" + minIndex);
            }
            Thread.sleep(tick(50));
        }
    }

    private static TreeSet<Long> snapshotIndexes(File snapshotDir, long minIndex) {
        TreeSet<Long> result = new TreeSet<>();
        File[] files = snapshotDir.listFiles(f -> f.isFile() && f.getName().endsWith(".idx"));
        if (files == null) {
            return result;
        }
        for (File file : files) {
            try {
                String str = readStatusFile(file).get("lastIncludedIndex");
                if (str == null) {
                    continue;
                }
                long index = Long.parseLong(str);
                if (index >= minIndex) {
                    result.add(index);
                }
            } catch (Exception e) {
                log.debug("read snapshot idx fail: {}", file, e);
            }
        }
        return result;
    }

    private static long readFirstValidIndex(File statusFile) {
        try {
            String str = readStatusFile(statusFile).get("firstValidIndex");
            return str == null ? -1L : Long.parseLong(str);
        } catch (Exception e) {
            return -1L;
        }
    }

    private static Map<String, String> readStatusFile(File file) throws IOException {
        byte[] data = Files.readAllBytes(file.toPath());
        Map<String, String> result = new HashMap<>();
        if (data.length <= 8) {
            return result;
        }
        Properties props = new Properties();
        props.load(new StringReader(new String(data, 8, data.length - 8, StandardCharsets.UTF_8)));
        for (String key : props.stringPropertyNames()) {
            result.put(key, props.getProperty(key));
        }
        return result;
    }
}
