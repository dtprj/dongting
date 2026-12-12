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

    private final Object registration;
    final Server[] servers; // Replaced only on membership changes, never modified in place.
    final Server readCache;
    final long leaderVersion;
    volatile long firstFailMillis;

    // Only access on the current snapshot under the RaftClient lock.
    LeaderLookup leaderLookup;
    ReadServerLookup readLookup;
    DtTime lastFindLeaderFailTime;

    static final class Server {
        final RaftNode node;
        long lastFailureMillis;
        volatile long readRefreshMillis; // refreshed by successful reads without locking

        Server(RaftNode node) {
            this.node = node;
        }
    }

    static GroupInfo forServers(int groupId, GroupInfo old, int[] ids, Map<Integer, RaftNode> nodes) {
        Server[] servers = new Server[ids.length];
        for (int i = 0; i < ids.length; i++) {
            RaftNode node = nodes.get(ids[i]);
            if (node == null) {
                throw new RaftException("node " + ids[i] + " not exist");
            }
            Server existing = old == null ? null : old.server(node);
            servers[i] = existing == null ? new Server(node) : existing;
        }
        if (old == null) {
            return new GroupInfo(groupId, servers);
        }
        RaftNode leader = findServer(servers, old.leader) == null ? null : old.leader;
        Server read = findServer(servers, old.readServer);
        long version = leader == old.leader ? old.leaderVersion : old.leaderVersion + 1;
        GroupInfo updated = new GroupInfo(old, servers, leader, read, version);
        updated.lastFindLeaderFailTime = null;
        return updated;
    }

    private GroupInfo(int groupId, Server[] servers) {
        this.groupId = groupId;
        this.registration = new Object();
        this.servers = servers;
        this.leader = null;
        this.readServer = null;
        this.readCache = null;
        this.leaderVersion = 0;
    }

    private GroupInfo(GroupInfo old, Server[] servers, RaftNode leader, Server readCache, long leaderVersion) {
        this.groupId = old.groupId;
        this.registration = old.registration;
        this.servers = servers;
        this.leader = leader;
        this.readServer = readCache == null ? null : readCache.node;
        this.readCache = readCache;
        this.leaderVersion = leaderVersion;
        if (leaderVersion == old.leaderVersion) {
            this.firstFailMillis = old.firstFailMillis;
        }
        this.leaderLookup = old.leaderLookup;
        this.readLookup = old.readLookup;
        this.lastFindLeaderFailTime = old.lastFindLeaderFailTime;
    }

    GroupInfo withLeader(RaftNode leader) {
        return new GroupInfo(this, servers, leader, readCache, leaderVersion + 1);
    }

    GroupInfo renewLeaderVersion() {
        GroupInfo updated = withLeader(leader);
        updated.firstFailMillis = firstFailMillis;
        return updated;
    }

    GroupInfo withReadServer(Server server) {
        return new GroupInfo(this, servers, leader, server, leaderVersion);
    }

    boolean isLeaderHealthy() {
        return leader != null && leader.peer.status == PeerStatus.connected && firstFailMillis == 0;
    }

    boolean canSendToLeader() {
        if (leader == null || leader.peer.status != PeerStatus.connected) {
            return false;
        }
        long firstFailMillis = this.firstFailMillis;
        if (firstFailMillis == 0) {
            return true;
        }
        long age = System.currentTimeMillis() - firstFailMillis;
        return age >= 0 && age < 1_000;
    }

    /** A registration survives membership changes but ends when the group is removed. */
    public boolean sameRegistration(GroupInfo other) {
        return registration == other.registration;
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
