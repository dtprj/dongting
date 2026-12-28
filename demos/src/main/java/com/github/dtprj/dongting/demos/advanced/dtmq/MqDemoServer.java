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
package com.github.dtprj.dongting.demos.advanced.dtmq;

import com.github.dtprj.dongting.buf.DefaultPoolFactory;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.NoopPerfCallback;
import com.github.dtprj.dongting.demos.advanced.GroupId;
import com.github.dtprj.dongting.dtkv.server.DtKV;
import com.github.dtprj.dongting.dtkv.server.KvServerConfig;
import com.github.dtprj.dongting.dtkv.server.KvServerUtil;
import com.github.dtprj.dongting.dtmq.server.DtMQ;
import com.github.dtprj.dongting.dtmq.server.MqServerConfig;
import com.github.dtprj.dongting.dtmq.server.MqServerUtil;
import com.github.dtprj.dongting.raft.server.DefaultRaftFactory;
import com.github.dtprj.dongting.raft.server.RaftGroupConfig;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftServer;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.raft.sm.StateMachine;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Run DtMQ and DtKV on one node, then run MqDemoProducer and MqDemoConsumer separately.
 */
public class MqDemoServer implements GroupId {
    public static void main(String[] args) {
        RaftServerConfig config = new RaftServerConfig();
        config.nodeId = 1;
        config.servers = "1,127.0.0.1:4001";
        config.replicatePort = 4001;
        config.servicePort = 5001;

        List<RaftGroupConfig> groups = List.of(group(DTMQ_MESSAGES), group(DTKV_OFFSETS));
        DefaultRaftFactory factory = new DefaultRaftFactory(DefaultPoolFactory.INSTANCE) {
            @Override
            public StateMachine createStateMachine(RaftGroupConfigEx groupConfig) {
                if (groupConfig.groupId == DTMQ_MESSAGES) {
                    return new DtMQ(groupConfig, new MqServerConfig());
                }
                return new DtKV(groupConfig, new KvServerConfig());
            }
        };
        RaftServer server = new RaftServer(config, groups, factory);
        MqServerUtil.initMqServer(server);
        KvServerUtil.initKvServer(server, NoopPerfCallback.INSTANCE);
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(new DtTime(5, TimeUnit.SECONDS))));
    }

    private static RaftGroupConfig group(int groupId) {
        RaftGroupConfig group = RaftGroupConfig.newInstance(groupId, "1", "");
        group.dataDir = "target/raft_data_group" + groupId + "_node1";
        return group;
    }
}
