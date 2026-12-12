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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.raft.GroupInfo.LeaderRoute;
import com.github.dtprj.dongting.raft.GroupInfo.Server;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl.LeaderLookup;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl.ReadServerLookup;

/** One instance per group until removal. Mutations are guarded by the RaftClient lock unless noted. */
final class GroupState {
    final int groupId;
    volatile GroupInfo info; // null after removal
    LeaderLookup leaderLookup;
    DtTime lastFindLeaderFailTime;
    ReadServerLookup readLookup; // guarded by this, also registered under the watch lock

    GroupState(int groupId) {
        this.groupId = groupId;
    }

    void setLeader(RaftNode leader) {
        GroupInfo current = info;
        info = new GroupInfo(this, current.servers, new LeaderRoute(leader), current.readCache);
    }

    void renewLeaderRoute() {
        GroupInfo current = info;
        if (current.leader != null) {
            LeaderRoute route = new LeaderRoute(current.leader);
            route.firstFailMillis = current.route.firstFailMillis;
            info = new GroupInfo(this, current.servers, route, current.readCache);
        }
    }

    GroupInfo cacheReadServer(Server server) {
        GroupInfo current = info;
        server.readRefreshMillis = System.currentTimeMillis();
        if (current.readCache != server) {
            current = new GroupInfo(this, current.servers, current.route, server);
            info = current;
        }
        return current;
    }

    void markReadServerFailed(RaftNode node) {
        GroupInfo current = info;
        Server server = current.server(node);
        if (server != null) {
            server.lastFailureMillis = System.currentTimeMillis();
            if (current.readCache == server) {
                info = new GroupInfo(this, current.servers, current.route, null);
            }
        }
    }
}
