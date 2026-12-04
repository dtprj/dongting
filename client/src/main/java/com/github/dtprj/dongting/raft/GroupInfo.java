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

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/**
 * @author huangli
 */
public class GroupInfo {
    public static final long READ_SERVER_TTL_MILLIS = 15_000;

    public final int groupId;
    public final List<RaftNode> servers;
    // generation of (servers, leader, leaderFuture), overflow is allowed
    public final int serversEpoch;
    public final RaftNode leader;

    final CompletableFuture<GroupInfo> leaderFuture;
    final DtTime leaderFailTime;
    final DtTime lastFindLeaderFailTime;

    // best-effort cache of a node that was ready for local read, it may lag behind the real status
    public final RaftNode readServer;
    public volatile long readServerRefreshMillis;
    public final RaftNode lastFailedReadServer;
    public final long lastReadServerFailMillis;

    private GroupInfo(int groupId, List<RaftNode> servers, int serversEpoch, RaftNode leader,
                      CompletableFuture<GroupInfo> leaderFuture, DtTime leaderFailTime,
                      DtTime lastFindLeaderFailTime, RaftNode readServer, long readServerRefreshMillis,
                      RaftNode lastFailedReadServer, long lastReadServerFailMillis) {
        this.groupId = groupId;
        this.servers = Objects.requireNonNull(servers, "servers");
        this.serversEpoch = serversEpoch;
        this.leader = leader;
        this.leaderFuture = leaderFuture;
        this.leaderFailTime = leaderFailTime;
        this.lastFindLeaderFailTime = lastFindLeaderFailTime;
        this.readServer = readServer;
        this.lastFailedReadServer = lastFailedReadServer;
        this.lastReadServerFailMillis = lastReadServerFailMillis;
        if (readServerRefreshMillis != 0) {
            this.readServerRefreshMillis = readServerRefreshMillis;
        }
    }

    static GroupInfo newGroup(int groupId, List<RaftNode> servers) {
        return new GroupInfo(groupId, servers, ThreadLocalRandom.current().nextInt(), null,
                new CompletableFuture<>(), null, null, null, 0, null, 0);
    }

    GroupInfo replaceServers(List<RaftNode> servers, RaftNode leader, boolean findLeader) {
        // a read server still in the list stays valid
        RaftNode rs = servers.contains(readServer) ? readServer : null;
        RaftNode failed = servers.contains(lastFailedReadServer) ? lastFailedReadServer : null;
        return new GroupInfo(groupId, servers, serversEpoch + 1, leader,
                findLeader ? new CompletableFuture<>() : null, null, null, rs, rs == null ? 0 : readServerRefreshMillis,
                failed, failed == null ? 0 : lastReadServerFailMillis);
    }

    GroupInfo withLeader(RaftNode leader) {
        return copyWith(leader, null, null, null);
    }

    GroupInfo withoutLeader() {
        return copyWith(null, null, null, null);
    }

    GroupInfo startFindLeader() {
        return copyWith(leader, new CompletableFuture<>(), null, null);
    }

    GroupInfo withLeaderFailTime() {
        return copyWith(leader, leaderFuture, new DtTime(), null);
    }

    GroupInfo withFindLeaderFailTime() {
        return copyWith(null, null, null, new DtTime());
    }

    // servers never change here, so leader/leaderFuture identity decides the generation
    private GroupInfo copyWith(RaftNode leader, CompletableFuture<GroupInfo> leaderFuture,
                               DtTime lastLeaderFailTime, DtTime lastFindFailTime) {
        boolean sameGeneration = leader == this.leader && leaderFuture == this.leaderFuture;
        return new GroupInfo(groupId, servers, sameGeneration ? serversEpoch : serversEpoch + 1,
                leader, leaderFuture, lastLeaderFailTime, lastFindFailTime, readServer, readServerRefreshMillis,
                lastFailedReadServer, lastReadServerFailMillis);
    }

    GroupInfo withReadServer(RaftNode node) {
        return new GroupInfo(groupId, servers, serversEpoch, leader, leaderFuture,
                leaderFailTime, lastFindLeaderFailTime, node, System.currentTimeMillis(),
                lastFailedReadServer == node ? null : lastFailedReadServer,
                lastFailedReadServer == node ? 0 : lastReadServerFailMillis);
    }

    GroupInfo withReadServerFailure(RaftNode node) {
        RaftNode rs = readServer == node ? null : readServer;
        return new GroupInfo(groupId, servers, serversEpoch, leader, leaderFuture, leaderFailTime,
                lastFindLeaderFailTime, rs, rs == null ? 0 : readServerRefreshMillis, node, System.currentTimeMillis());
    }

    public boolean contains(RaftNode node) {
        for (int size = servers.size(), i = 0; i < size; i++) {
            if (servers.get(i).nodeId == node.nodeId && servers.get(i).hostPort.equals(node.hostPort)) {
                return true;
            }
        }
        return false;
    }
}
