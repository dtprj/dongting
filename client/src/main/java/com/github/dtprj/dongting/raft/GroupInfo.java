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

    public final int groupId;
    public final List<RaftNode> servers;
    // generation of (servers, leader, leaderFuture), overflow is allowed
    public final int serversEpoch;
    public final RaftNode leader;

    final CompletableFuture<GroupInfo> leaderFuture;
    final DtTime lastLeaderFailTime;
    final DtTime lastFindLeaderFailTime;

    private GroupInfo(int groupId, List<RaftNode> servers, int serversEpoch, RaftNode leader,
                      CompletableFuture<GroupInfo> leaderFuture, DtTime lastLeaderFailTime,
                      DtTime lastFindLeaderFailTime) {
        this.groupId = groupId;
        this.servers = Objects.requireNonNull(servers, "servers");
        this.serversEpoch = serversEpoch;
        this.leader = leader;
        this.leaderFuture = leaderFuture;
        this.lastLeaderFailTime = lastLeaderFailTime;
        this.lastFindLeaderFailTime = lastFindLeaderFailTime;
    }

    static GroupInfo newGroup(int groupId, List<RaftNode> servers) {
        return new GroupInfo(groupId, servers, ThreadLocalRandom.current().nextInt(), null,
                new CompletableFuture<>(), null, null);
    }

    GroupInfo replaceServers(List<RaftNode> servers, RaftNode leader, boolean findLeader) {
        return new GroupInfo(groupId, servers, serversEpoch + 1, leader,
                findLeader ? new CompletableFuture<>() : null, null, null);
    }

    GroupInfo withLeader(RaftNode leader) {
        return copyWith(serversEpoch + 1, leader, null, null, null);
    }

    GroupInfo withoutLeader() {
        return copyWith(serversEpoch + 1, null, null, null, null);
    }

    GroupInfo startFindLeader() {
        return copyWith(serversEpoch + 1, leader, new CompletableFuture<>(), null, null);
    }

    GroupInfo withLeaderFailTime() {
        // keep epoch and the same leaderFuture: this metadata-only update must not cancel an in-flight find
        return copyWith(serversEpoch, leader, leaderFuture, new DtTime(), null);
    }

    GroupInfo withFindLeaderFailTime() {
        return copyWith(serversEpoch + 1, null, null, null, new DtTime());
    }

    private GroupInfo copyWith(int serversEpoch, RaftNode leader, CompletableFuture<GroupInfo> leaderFuture,
                               DtTime lastLeaderFailTime, DtTime lastFindFailTime) {
        return new GroupInfo(groupId, servers, serversEpoch, leader, leaderFuture,
                lastLeaderFailTime, lastFindFailTime);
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
