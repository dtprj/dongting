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
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl.LeaderLookup;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl.ReadServerLookup;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** One instance per group until removal. Mutations are guarded by the RaftClient lock unless noted. */
final class GroupState {
    final int groupId;
    volatile GroupInfo info; // null after removal, even if the groupId is reused
    List<Server> members = Collections.emptyList();
    LeaderLookup leaderLookup;
    DtTime lastFindLeaderFailTime;
    ReadServerLookup readLookup; // guarded by this, also registered under the watch lock

    GroupState(int groupId) {
        this.groupId = groupId;
    }

    // RPC feedback belongs to one leader route, independent of read-server changes.
    static final class LeaderRoute {
        final RaftNode node;
        volatile DtTime firstFailTime;

        LeaderRoute(RaftNode node, DtTime firstFailTime) {
            this.node = node;
            this.firstFailTime = firstFailTime;
        }

        boolean isHealthy() {
            return node != null && node.peer.status == PeerStatus.connected && firstFailTime == null;
        }
    }

    static final class Server {
        final RaftNode node;
        long lastFailureMillis;
        volatile long readRefreshMillis; // refreshed by successful reads without locking

        Server(RaftNode node) {
            this.node = node;
        }
    }

    Server server(RaftNode node) {
        for (int i = 0, size = members.size(); i < size; i++) {
            Server server = members.get(i);
            if (server.node == node) {
                return server;
            }
        }
        return null;
    }

    void replaceServers(List<RaftNode> nodes) {
        List<Server> updated = new ArrayList<>(nodes.size());
        for (RaftNode node : nodes) {
            Server existing = server(node);
            updated.add(existing == null ? new Server(node) : existing);
        }
        members = updated;
        GroupInfo old = info;
        LeaderRoute route = old != null && nodes.contains(old.leader)
                ? new LeaderRoute(old.leader, old.route.firstFailTime) : new LeaderRoute(null, null);
        Server read = old != null && nodes.contains(old.readServer) ? old.readCache : null;
        lastFindLeaderFailTime = null;
        info = new GroupInfo(this, Collections.unmodifiableList(nodes), route, read);
    }

    void setLeader(RaftNode leader, DtTime firstFailTime) {
        GroupInfo current = info;
        info = new GroupInfo(this, current.servers, new LeaderRoute(leader, firstFailTime), current.readCache);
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
        Server server = server(node);
        if (server != null) {
            server.lastFailureMillis = System.currentTimeMillis();
            GroupInfo current = info;
            if (current.readCache == server) {
                info = new GroupInfo(this, current.servers, current.route, null);
            }
        }
    }
}
