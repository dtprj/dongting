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
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.FileInputStream;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Bootstrap smoke test using the distribution's default config with dtkv and dtmq groups sharing one RaftClient.
 *
 * @author huangli
 */
public class BootstrapIT {
    private static final DtLog log = DtLogs.getLogger(BootstrapIT.class);

    private static final int KV_GROUP_ID = 1;
    private static final int MQ_GROUP_ID = 2;
    private static final int[] NODE_IDS = {1};

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testDefaultGroups() throws Exception {
        File dirFile = TestDir.createTestDir(BootstrapIT.class.getSimpleName());
        Path dir = dirFile.toPath();
        try (ItCluster cluster = new ItCluster(dir, NODE_IDS, NODE_IDS)) {
            ProcessConfig config = cluster.getConfigs().get(0);
            Properties props = new Properties();
            try (FileInputStream in = new FileInputStream(new File(ItUtil.findDistDir(), "conf/servers.properties"))) {
                props.load(in);
            }
            props.setProperty("servers", ItUtil.formatReplicateServers(NODE_IDS));
            props.setProperty("group." + MQ_GROUP_ID + ".maxPullLimit", "1");
            ConfigFileGenerator.writeConfigFile(props, config.serversFile);

            cluster.start(tick(10));
            try (ClusterValidator validator = new ClusterValidator(cluster)) {
                validator.initialize(NODE_IDS, KV_GROUP_ID);
                validator.waitForClusterConsistency(KV_GROUP_ID, NODE_IDS, tick(10));
                validator.waitForClusterConsistency(MQ_GROUP_ID, NODE_IDS, tick(10));
                log.info("Both default groups are ready");

                KvClient kv = new KvClient();
                cluster.addClient(kv);
                MqClient mq = new MqClient(new MqClientConfig(), kv.getRaftClient());
                cluster.addClient(mq);
                kv.start();
                mq.start();
                kv.getRaftClient().clientAddNode(ItUtil.formatServiceServers(NODE_IDS));
                kv.getRaftClient().getGroupInfoManager().addOrUpdateGroup(KV_GROUP_ID, NODE_IDS);
                kv.getRaftClient().getGroupInfoManager().addOrUpdateGroup(MQ_GROUP_ID, NODE_IDS);

                byte[] key = {1};
                byte[] value = {2, 3};
                kv.put(KV_GROUP_ID, key, value);
                assertArrayEquals(value, kv.get(KV_GROUP_ID, key).data);

                mq.send(MQ_GROUP_ID, new DtMsg(1, null, value));
                mq.send(MQ_GROUP_ID, new DtMsg(1, null, key));
                MqPullResp batch = mq.pull(MQ_GROUP_ID, 1, 0, 2, 1024, 0);
                assertEquals(1, batch.count, "group.2.maxPullLimit should limit pull size");
                assertEquals(1, batch.maxSeq);
                assertArrayEquals(value, batch.records.get(0).body);
                MqPullResp next = mq.pull(MQ_GROUP_ID, 1, batch.fromSeq + batch.count, 2, 1024, 0);
                assertEquals(1, next.count);
                assertArrayEquals(key, next.records.get(0).body);
            }
        }
        ItUtil.deleteDir(dirFile);
    }
}
