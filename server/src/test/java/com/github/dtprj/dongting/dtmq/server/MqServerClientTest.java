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
package com.github.dtprj.dongting.dtmq.server;

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.raft.server.RaftGroupConfig;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.ServerTestBase;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.test.TestUtil;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

class MqServerClientTest extends ServerTestBase {
    @Override
    protected void config(RaftGroupConfig config) {
        config.mqIdxItemsPerFile = 256;
    }

    @Override
    protected StateMachine createStateMachine(RaftGroupConfigEx config) {
        return new DtMQ(config, new MqServerConfig());
    }

    @Test
    void testSendAndPullByQueue() throws Exception {
        startAfterCreate = false;
        ServerInfo server = createServer(1, replicateServers(1), "1", "");
        MqClient client = new MqClient();
        try {
            MqServerUtil.initMqServer(server.raftServer);
            server.raftServer.start();
            waitStart(server);
            client.start();
            client.getRaftClient().clientAddNode(serviceServers(1));
            client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{1});

            DtMsg first = new DtMsg(11, new byte[]{7, -1}, new byte[]{1, 2}, -1, -1);
            client.send(groupId, first);
            assertEquals(-1, first.timestamp);
            assertEquals(-1, first.seq);
            client.send(groupId, new DtMsg(22, null, new byte[]{9}));
            CallbackFuture<Void> sent = new CallbackFuture<>();
            client.send(groupId, new DtMsg(11, null, new byte[]{3}), sent);
            sent.get(tick(3000), TimeUnit.MILLISECONDS);
            client.send(groupId, new DtMsg(11, null, new byte[]{4}));

            MqPullResp batch = client.pull(groupId, 11, 0, 2, 1024, 0);
            assertEquals(2, batch.count);
            assertEquals(2, batch.maxSeq);
            DtMsg received = batch.records.get(0);
            assertEquals(11, received.queueId);
            assertEquals(0, received.seq);
            assertTrue(received.timestamp > 0);
            assertArrayEquals(first.header, received.header);
            assertArrayEquals(first.body, received.body);
            assertEquals(1, batch.records.get(1).seq);
            assertArrayEquals(new byte[]{3}, batch.records.get(1).body);

            CallbackFuture<MqPullResp> pulled = new CallbackFuture<>();
            client.pull(groupId, 11, batch.fromSeq + batch.count, 2, 1024, 0, pulled);
            MqPullResp next = pulled.get(tick(3000), TimeUnit.MILLISECONDS);
            assertEquals(1, next.count);
            assertEquals(2, next.records.get(0).seq);
            assertArrayEquals(new byte[]{4}, next.records.get(0).body);

            MqPullResp other = client.pull(groupId, 22, 0, 2, 1024, 0);
            assertEquals(1, other.count);
            assertEquals(22, other.records.get(0).queueId);
            assertEquals(0, other.records.get(0).seq);
            assertArrayEquals(new byte[]{9}, other.records.get(0).body);
        } finally {
            TestUtil.stop(client);
            waitStop(server);
        }
    }
}
