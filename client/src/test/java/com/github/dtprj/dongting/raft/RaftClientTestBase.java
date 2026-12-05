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
package com.github.dtprj.dongting.raft;

import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.net.PeerStatus;
import org.junit.jupiter.api.AfterEach;

/**
 * @author huangli
 */
abstract class RaftClientTestBase {

    protected TestRaftClient client;

    @AfterEach
    public void afterTest() {
        TestUtil.stop(client);
        client = null;
    }

    // ==================== Helper Methods ====================

    protected void setupNodes() {
        client.clientAddNode("1,127.0.0.1:40001;2,127.0.0.1:40002;3,127.0.0.1:40003");
        client.getNode(1).peer.status = PeerStatus.connected;
        client.getNode(2).peer.status = PeerStatus.connected;
        client.getNode(3).peer.status = PeerStatus.connected;
    }

    protected void setupGroupWithLeader() {
        // queryRaftServerStatus default returns leaderId=2
        client.getGroupInfoManager().addOrUpdateGroup(1, new int[]{1, 2, 3});
    }

    protected static QueryStatusResp createStatusResp(int groupId, int leaderId) {
        QueryStatusResp resp = new QueryStatusResp();
        resp.groupId = groupId;
        resp.leaderId = leaderId;
        resp.setInitFinished(true);
        resp.setGroupReady(true);
        return resp;
    }
}
