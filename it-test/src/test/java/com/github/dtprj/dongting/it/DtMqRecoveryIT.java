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
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.StopResult;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.it.support.MqTestHelper;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTMQ;
import static com.github.dtprj.dongting.it.support.MqTestHelper.data;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MQ local recovery tests using a single node and real data files.
 *
 * @author huangli
 */
public class DtMqRecoveryIT {
    private static final DtLog log = DtLogs.getLogger(DtMqRecoveryIT.class);

    private static final int NODE_ID = 1;
    private static final int GROUP_ID = 1;
    private static final int[] NODE_IDS = {NODE_ID};
    private static final long QUEUE_A = 1;
    private static final long QUEUE_B = 2;
    private static final int MQ_IDX_ITEMS_PER_FILE = 128;
    private static final int MQ_IDX_CACHE_BLOCKS = 1;
    private static final long LOG_FILE_SIZE = 64 * 1024;
    private static final int PAGE_LIMIT = 20;
    private static final int BYTES_LIMIT = 8192;
    private static final int A_QUEUE_A_COUNT = 140;
    private static final int A_QUEUE_B_COUNT = 5;
    private static final int B_QUEUE_A_COUNT = 20;
    private static final int B_QUEUE_B_COUNT = 3;
    private static final int C_QUEUE_A_COUNT = 5;
    private static final int C_QUEUE_B_COUNT = 2;

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void testMqRecoveryFromSnapshotAndLog() throws Exception {
        File dirFile = TestDir.createTestDir(DtMqRecoveryIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        MqTestHelper model = new MqTestHelper(GROUP_ID, PAGE_LIMIT, BYTES_LIMIT);

        GroupDefinition group = ItUtil.withSmallStorage(
                        new GroupDefinition(GROUP_ID, DTMQ, NODE_IDS, new int[0]))
                .override("mqIdxItemsPerFile", MQ_IDX_ITEMS_PER_FILE)
                .override("mqIdxCacheBlocks", MQ_IDX_CACHE_BLOCKS)
                .override("logFileSize", LOG_FILE_SIZE);

        try (ItCluster cluster = new ItCluster(dir, NODE_IDS, NODE_IDS, group);
             ClusterValidator validator = new ClusterValidator(cluster)) {
            cluster.start(tick(10));
            validator.initialize(NODE_IDS, GROUP_ID);
            validator.waitForConfig(GROUP_ID, NODE_IDS, Set.of(NODE_ID), Set.of(), tick(30));
            validator.waitForLeader(GROUP_ID, NODE_IDS, tick(30));

            ProcessConfig config = cluster.getConfig(NODE_ID);
            File groupDir = new File(new File(config.nodeDir, "data"), String.valueOf(GROUP_ID));
            File logDir = new File(groupDir, "log");
            File snapshotDir = new File(groupDir, "snapshot");
            File mqIdxDir = new File(groupDir, "mqIdx");

            log.info("Step 1: write A and read it back");
            MqClient client = openClient(cluster);
            sendBatchA(client, model);
            waitApplied(validator);
            model.readAllQueues(client);
            assertTrue(countFiles(logDir) >= 2, "raft log files should cross file boundary: "
                    + countFiles(logDir));
            client.stop(new DtTime(tick(5), TimeUnit.SECONDS));

            log.info("Step 2: graceful stop, verify snapshot and MQ index files");
            StopResult stopResult = cluster.stopNode(NODE_ID, tick(30));
            assertEquals(StopResult.GRACEFUL, stopResult);
            assertTrue(countFiles(snapshotDir, ".data") > 0, "snapshot data file not found");
            assertTrue(countFiles(snapshotDir, ".idx") > 0, "snapshot index file not found");
            assertTrue(countFiles(new File(mqIdxDir, String.valueOf(QUEUE_A))) >= 2,
                    "MQ index files should cross file boundary for queue " + QUEUE_A);
            assertTrue(countFiles(new File(mqIdxDir, String.valueOf(QUEUE_B))) >= 1,
                    "MQ index file not found for queue " + QUEUE_B);
            assertNonEmptyFiles(snapshotDir);
            List<String> snapshotFiles = fileNames(snapshotDir);

            log.info("Step 3: restart and read A from snapshot");
            assertNotNull(cluster.startNode(NODE_ID, tick(30)));
            validator.waitForLeader(GROUP_ID, NODE_IDS, tick(30));
            client = openClient(cluster);
            model.readAllQueues(client);

            log.info("Step 4: write and confirm B, then force kill without snapshot");
            sendBatchB(client, model);
            waitApplied(validator);
            model.readAllQueues(client);
            assertEquals(snapshotFiles, fileNames(snapshotDir));
            client.stop(new DtTime(tick(5), TimeUnit.SECONDS));

            log.info("Step 5: force kill and verify no new snapshot");
            cluster.forceStopNode(NODE_ID);
            assertEquals(snapshotFiles, fileNames(snapshotDir));

            log.info("Step 6: restart and verify A and B");
            assertNotNull(cluster.startNode(NODE_ID, tick(30)));
            validator.waitForLeader(GROUP_ID, NODE_IDS, tick(30));
            client = openClient(cluster);
            model.readAllQueues(client);

            log.info("Step 7: write C and verify continuity");
            sendBatchC(client, model);
            waitApplied(validator);
            model.readAllQueues(client);
        }
        ItUtil.deleteDir(dirFile);
    }

    private static MqClient openClient(ItCluster cluster) throws Exception {
        MqClient client = new MqClient();
        cluster.addClient(client);
        client.start();
        client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(NODE_IDS));
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, NODE_IDS);
        assertNotNull(client.getRaftClient().getGroupInfoManager().fetchLeader(GROUP_ID)
                .get(tick(10), TimeUnit.SECONDS).leader);
        return client;
    }

    private static void waitApplied(ClusterValidator validator) throws Exception {
        QueryStatusResp status = validator.queryNodeStatus(GROUP_ID, NODE_IDS).get(NODE_ID);
        assertNotNull(status, "No status for node " + NODE_ID);
        validator.waitForApplied(GROUP_ID, NODE_IDS, status.commitIndex, tick(30));
    }

    private static void sendBatchA(MqClient client, MqTestHelper model) {
        for (int i = 0; i < A_QUEUE_A_COUNT; i++) {
            model.sendSync(client, QUEUE_A, i % 7 == 0 ? new byte[]{(byte) i} : null, data(512, i));
        }
        for (int i = 0; i < A_QUEUE_B_COUNT; i++) {
            model.sendSync(client, QUEUE_B, new byte[]{(byte) (100 + i), -1}, data(64, 200 + i));
        }
    }

    private static void sendBatchB(MqClient client, MqTestHelper model) {
        for (int i = 0; i < B_QUEUE_A_COUNT; i++) {
            model.sendSync(client, QUEUE_A, null, data(256, 300 + i));
        }
        for (int i = 0; i < B_QUEUE_B_COUNT; i++) {
            model.sendSync(client, QUEUE_B, new byte[]{(byte) (150 + i)}, data(32, 400 + i));
        }
    }

    private static void sendBatchC(MqClient client, MqTestHelper model) {
        for (int i = 0; i < C_QUEUE_A_COUNT; i++) {
            model.sendSync(client, QUEUE_A, new byte[]{(byte) (200 + i)}, data(128, 500 + i));
        }
        for (int i = 0; i < C_QUEUE_B_COUNT; i++) {
            model.sendSync(client, QUEUE_B, null, data(16, 600 + i));
        }
    }

    private static int countFiles(File dir) {
        return countFiles(dir, null);
    }

    private static int countFiles(File dir, String suffix) {
        File[] files = dir.listFiles(f -> f.isFile() && (suffix == null || f.getName().endsWith(suffix)));
        return files == null ? 0 : files.length;
    }

    private static void assertNonEmptyFiles(File dir) {
        File[] files = dir.listFiles(File::isFile);
        assertNotNull(files);
        assertTrue(files.length > 0, "No files in " + dir);
        for (File file : files) {
            assertTrue(file.length() > 0, "Empty file: " + file);
        }
    }

    private static List<String> fileNames(File dir) {
        List<String> result = new ArrayList<>();
        File[] files = dir.listFiles(File::isFile);
        if (files != null) {
            for (File file : files) {
                result.add(file.getName());
            }
        }
        result.sort(null);
        return result;
    }

}
