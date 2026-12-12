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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/**
 * @author huangli
 */
public class GroupInfo {
    static final long READ_SERVER_TTL_MILLIS = 15_000;

    public final int groupId;
    public final List<Server> servers;
    // Generation of the members, leader and leader lookup attempt; overflow is allowed.
    final int generation;
    public final RaftNode leader;

    final CompletableFuture<GroupInfo> leaderFuture;
    final DtTime firstLeaderFailTime;
    final DtTime lastFindLeaderFailTime;

    // best-effort cache of a node that was ready for local read, it may lag behind the real status
    public final RaftNode readServer;
    volatile long readServerRefreshMillis;

    public static final class Server {
        public final RaftNode node;
        long lastFailureMillis; // guarded by the RaftClient lock

        private Server(RaftNode node) {
            this.node = node;
        }
    }

    private static List<Server> buildServers(List<RaftNode> nodes, GroupInfo previous) {
        List<Server> servers = new ArrayList<>(nodes.size());
        for (RaftNode node : nodes) {
            Server existing = previous == null ? null : previous.server(node);
            servers.add(existing == null ? new Server(node) : existing);
        }
        return Collections.unmodifiableList(servers);
    }

    private GroupInfo(int groupId, List<Server> servers, int generation, RaftNode leader,
                      CompletableFuture<GroupInfo> leaderFuture, DtTime firstLeaderFailTime,
                      DtTime lastFindLeaderFailTime, RaftNode readServer, long readServerRefreshMillis) {
        this.groupId = groupId;
        this.servers = servers;
        this.generation = generation;
        this.leader = leader;
        this.leaderFuture = leaderFuture;
        this.firstLeaderFailTime = firstLeaderFailTime;
        this.lastFindLeaderFailTime = lastFindLeaderFailTime;
        this.readServer = readServer;
        if (readServerRefreshMillis != 0) {
            this.readServerRefreshMillis = readServerRefreshMillis;
        }
    }

    static GroupInfo newGroup(int groupId, List<RaftNode> nodes) {
        return new GroupInfo(groupId, buildServers(nodes, null), ThreadLocalRandom.current().nextInt(), null,
                new CompletableFuture<>(), null, null, null, 0);
    }

    GroupInfo replaceServers(List<RaftNode> nodes, RaftNode leader, boolean findLeader) {
        RaftNode rs = readServer != null && nodes.contains(readServer) ? readServer : null;
        return new GroupInfo(groupId, buildServers(nodes, this), generation + 1, leader,
                findLeader ? pendingLeaderFuture() : null, null, null, rs, rs == null ? 0 : readServerRefreshMillis);
    }

    GroupInfo withLeader(RaftNode leader) {
        return copyWith(leader, null, null, null);
    }

    GroupInfo withoutLeader() {
        return copyWith(null, null, null, null);
    }

    GroupInfo invalidateLeader() {
        if (leaderFuture == null) {
            return withoutLeader();
        }
        // Keep the generation of the in-flight lookup so its reply can still complete the future.
        return new GroupInfo(groupId, servers, generation, null, leaderFuture, null, null,
                readServer, readServerRefreshMillis);
    }

    GroupInfo startFindLeader() {
        return new GroupInfo(groupId, servers, generation + 1, leader, pendingLeaderFuture(),
                firstLeaderFailTime, null, readServer, readServerRefreshMillis);
    }

    private CompletableFuture<GroupInfo> pendingLeaderFuture() {
        return leaderFuture == null ? new CompletableFuture<>() : leaderFuture;
    }

    GroupInfo cancelFindLeader() {
        return copyWith(leader, null, firstLeaderFailTime, null);
    }

    GroupInfo withFirstLeaderFailTime() {
        return copyWith(leader, leaderFuture, new DtTime(), null);
    }

    GroupInfo withFindLeaderFailTime() {
        return copyWith(null, null, null, new DtTime());
    }

    private GroupInfo copyWith(RaftNode leader, CompletableFuture<GroupInfo> leaderFuture,
                               DtTime firstLeaderFailTime, DtTime lastFindFailTime) {
        boolean sameGeneration = leader == this.leader && leaderFuture == this.leaderFuture;
        return new GroupInfo(groupId, servers, sameGeneration ? generation : generation + 1,
                leader, leaderFuture, firstLeaderFailTime, lastFindFailTime, readServer, readServerRefreshMillis);
    }

    GroupInfo withReadServer(RaftNode node) {
        return new GroupInfo(groupId, servers, generation, leader, leaderFuture,
                firstLeaderFailTime, lastFindLeaderFailTime, node, node == null ? 0 : System.currentTimeMillis());
    }

    Server server(RaftNode node) {
        for (int size = servers.size(), i = 0; i < size; i++) {
            Server server = servers.get(i);
            if (server.node == node) {
                return server;
            }
        }
        return null;
    }

    public boolean contains(RaftNode node) {
        return server(node) != null;
    }
}
