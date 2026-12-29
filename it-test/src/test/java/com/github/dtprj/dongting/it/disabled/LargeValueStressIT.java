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

import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.it.support.KvRwStress;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Manual long-running concurrent workload with large values and per-write read-back.
 * Parameters: -DstressThreads, -DstressSeconds, -DstressLargeValueMinSize,
 * -DstressLargeValueMaxSize, -DstressLargeEvery.
 *
 * @author huangli
 */
@ManualIT
public class LargeValueStressIT {
    private static final DtLog log = DtLogs.getLogger(LargeValueStressIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};

    private static final int DEFAULT_THREADS = 4;
    private static final int DEFAULT_SECONDS = 30;
    private static final int DEFAULT_LARGE_VALUE_MIN_SIZE = 128 * 1024;
    private static final int DEFAULT_LARGE_VALUE_MAX_SIZE = 512 * 1024;
    private static final int DEFAULT_LARGE_EVERY = 1;

    @Test
    @Timeout(value = 24, unit = TimeUnit.HOURS)
    void testLargeValueStress() throws Exception {
        int threads = Integer.getInteger("stressThreads", DEFAULT_THREADS);
        long seconds = Integer.getInteger("stressSeconds", DEFAULT_SECONDS);
        int largeValueMinSize = Integer.getInteger("stressLargeValueMinSize", DEFAULT_LARGE_VALUE_MIN_SIZE);
        int largeValueMaxSize = Integer.getInteger("stressLargeValueMaxSize", DEFAULT_LARGE_VALUE_MAX_SIZE);
        int largeEvery = Integer.getInteger("stressLargeEvery", DEFAULT_LARGE_EVERY);

        File dirFile = TestDir.createTestDir(LargeValueStressIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        try (ItCluster cluster = new ItCluster(dir, ALL_NODE_IDS, ALL_NODE_IDS,
                new GroupDefinition(GROUP_ID, DTKV, MEMBER_IDS, OBSERVER_IDS));
             ClusterValidator validator = new ClusterValidator(cluster)) {
            cluster.start(tick(10));
            validator.initialize(ALL_NODE_IDS, GROUP_ID);
            validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, Set.of(1, 2, 3), Set.of(4), tick(30));
            int leaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(30));
            log.info("LargeValueStressIT cluster ready, leader {}", leaderId);

            KvClient client = new KvClient();
            cluster.addClient(client);
            client.start();
            client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);

            byte[] rootDir = "large".getBytes(StandardCharsets.UTF_8);
            KvRwStress.Config config = KvRwStress.Config.duration(threads,
                    TimeUnit.SECONDS.toMillis(seconds), largeValueMinSize, largeValueMaxSize, largeEvery);
            long startNanos = System.nanoTime();
            KvRwStress.Result result = KvRwStress.run(client, GROUP_ID, rootDir, config);
            log.info("LargeValueStressIT finished in {} ms, operations={}, bytes={}",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos),
                    result.totalOperations, result.totalBytes);

            int currentLeaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(30));
            QueryStatusResp leaderStatus = validator.queryNodeStatus(GROUP_ID, new int[]{currentLeaderId})
                    .get(currentLeaderId);
            assertNotNull(leaderStatus);
            long checkpoint = leaderStatus.commitIndex;
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpoint, tick(30));
            log.info("All replicas applied checkpoint {}", checkpoint);

            for (int i = 0; i < threads; i++) {
                if (result.lastValues[i] != null) {
                    KvNode node = client.get(GROUP_ID, KvRwStress.key(rootDir, i));
                    assertNotNull(node, "Missing key for thread " + i);
                    assertArrayEquals(result.lastValues[i], node.data);
                }
            }
        }
        ItUtil.deleteDir(dirFile);
    }
}
