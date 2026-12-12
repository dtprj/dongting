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

import java.util.Map;

/**
 * A snapshot of the client's routing information for a group.
 *
 * @author huangli
 */
public final class GroupInfo {
    public final int groupId;
    public final RaftNode leader;
    // Best-effort cache of a node that was ready for local reads.
    public final RaftNode readServer;

    final GroupState state;
    final Server[] servers; // Replaced only on membership changes, never modified in place.
    final LeaderRoute route;
    final Server readCache;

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

    static GroupInfo forServers(GroupState state, int[] ids, Map<Integer, RaftNode> nodes) {
        GroupInfo old = state.info;
        Server[] servers = new Server[ids.length];
        for (int i = 0; i < ids.length; i++) {
            RaftNode node = nodes.get(ids[i]);
            if (node == null) {
                throw new RaftException("node " + ids[i] + " not exist");
            }
            Server existing = old == null ? null : old.server(node);
            servers[i] = existing == null ? new Server(node) : existing;
        }
        LeaderRoute route = old != null && findServer(servers, old.leader) != null
                ? new LeaderRoute(old.leader, old.route.firstFailTime) : new LeaderRoute(null, null);
        Server read = old == null ? null : findServer(servers, old.readServer);
        return new GroupInfo(state, servers, route, read);
    }

    GroupInfo(GroupState state, Server[] servers, LeaderRoute route, Server readCache) {
        this.groupId = state.groupId;
        this.servers = servers;
        this.leader = route.node;
        this.readServer = readCache == null ? null : readCache.node;
        this.state = state;
        this.route = route;
        this.readCache = readCache;
    }

    boolean canSendToLeader() {
        if (leader == null || leader.peer.status != PeerStatus.connected) {
            return false;
        }
        DtTime failure = route.firstFailTime;
        return failure == null || System.nanoTime() - failure.createTimeNanos < 1_000_000_000;
    }

    /** A registration survives membership changes but ends when the group is removed. */
    public boolean sameRegistration(GroupInfo other) {
        return state == other.state;
    }

    /** True if both snapshots share the same membership revision. */
    public boolean sameMembership(GroupInfo other) {
        return servers == other.servers;
    }

    public int serverCount() {
        return servers.length;
    }

    public RaftNode serverAt(int index) {
        return servers[index].node;
    }

    public boolean contains(RaftNode node) {
        return server(node) != null;
    }

    Server server(RaftNode node) {
        return findServer(servers, node);
    }

    private static Server findServer(Server[] servers, RaftNode node) {
        for (Server server : servers) {
            if (server.node == node) {
                return server;
            }
        }
        return null;
    }

    public RaftNode findNode(int nodeId) {
        for (Server server : servers) {
            if (server.node.nodeId == nodeId) {
                return server.node;
            }
        }
        return null;
    }

    boolean hasServerIds(int[] ids) {
        if (servers.length != ids.length) {
            return false;
        }
        for (int id : ids) {
            if (findNode(id) == null) {
                return false;
            }
        }
        return true;
    }
}
