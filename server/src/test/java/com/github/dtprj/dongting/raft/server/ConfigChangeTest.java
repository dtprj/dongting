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
package com.github.dtprj.dongting.raft.server;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.admin.AdminRaftClient;
import com.github.dtprj.dongting.raft.test.TestUtil;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author huangli
 */
public class ConfigChangeTest extends ServerTestBase {

    public ConfigChangeTest() {
        super(false);
    }

    @Test
    void test() throws Exception {
        ServerInfo s2 = null, s3 = null, s4 = null;
        AdminRaftClient adminClient = new AdminRaftClient();
        try {
            DtTime timeout = new DtTime(10, TimeUnit.SECONDS);
            String servers = replicateServers(2, 3);
            String members = "2,3";
            s2 = createServer(2, servers, members, "");
            s3 = createServer(3, servers, members, "");
            waitStart(s2);
            waitStart(s3);

            adminClient.start();
            adminClient.clientAddNode(servers);
            adminClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{2, 3});
            adminClient.getGroupInfoManager().fetchLeader(groupId).get(2, TimeUnit.SECONDS);

            // prepare config change, remove one member
            CompletableFuture<Long> f = adminClient.prepareChange(groupId, Set.of(2, 3), Set.of(), Set.of(2), Set.of(), timeout);
            f.get(5, TimeUnit.SECONDS);

            // abort config change
            f = adminClient.abortChange(groupId, timeout);
            f.get(5, TimeUnit.SECONDS);

            // add new node
            CompletableFuture<Void> f1 = adminClient.serverAddNode(2, 4, "127.0.0.1", replicatePort(4));
            CompletableFuture<Void> f2 = adminClient.serverAddNode(3, 4, "127.0.0.1", replicatePort(4));
            f1.get(5, TimeUnit.SECONDS);
            f2.get(5, TimeUnit.SECONDS);

            // prepare config change, add one member
            f = adminClient.prepareChange(groupId, Set.of(2, 3), Set.of(), Set.of(2, 3, 4), Set.of(), timeout);
            long prepareIndex = f.get(5, TimeUnit.SECONDS);
            // commit config change
            f = adminClient.commitChange(groupId, prepareIndex, timeout);
            f.get(5, TimeUnit.SECONDS);

            int leaderId = adminClient.getGroupInfoManager().getGroup(groupId).leader.nodeId;
            CompletableFuture<QueryStatusResp> queryStatusFuture = adminClient.queryRaftServerStatus(leaderId, groupId);
            assertEquals(3, queryStatusFuture.get(5, TimeUnit.SECONDS).members.size());

            // start the new node
            s4 = createServer(4, replicateServers(2, 3, 4), "2,3,4", "");
            waitStart(s4);

            adminClient.clientAddNode(replicateServers(4));
            adminClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{2, 3, 4});

            // mark sure the new node has catch up
            long commitIndex = f.get();
            ServerInfo finalS4 = s4;
            WaitUtil.waitUtil(() -> finalS4.gc.raftStatus.getLastApplied() >= commitIndex, finalS4.gc.fiberGroup.getExecutor());

            // config change, remove the old members
            f = adminClient.prepareChange(groupId, Set.of(2, 3, 4), Set.of(), Set.of(4), Set.of(), timeout);
            prepareIndex = f.get(5, TimeUnit.SECONDS);

            // ensure the new node is leader before commit
            transferLeaderTo(adminClient, 4, s2, s3, s4);
            leaderId = 4;

            // commit config change
            f = adminClient.commitChange(groupId, prepareIndex, timeout);
            f.get(5, TimeUnit.SECONDS);

            queryStatusFuture = adminClient.queryRaftServerStatus(leaderId, groupId);
            assertEquals(1, queryStatusFuture.get(5, TimeUnit.SECONDS).members.size());

            // remove the new node from server and client side
            f1 = adminClient.serverRemoveNode(4, 2);
            f2 = adminClient.serverRemoveNode(4, 3);
            f1.get(5, TimeUnit.SECONDS);
            f2.get(5, TimeUnit.SECONDS);

            adminClient.getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{4});
            adminClient.clientRemoveNode(2, 3);
        } finally {
            TestUtil.stop(adminClient);
            waitStop(s2);
            waitStop(s3);
            waitStop(s4);
        }
    }
}
