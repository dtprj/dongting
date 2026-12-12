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

import java.util.List;

/**
 * A snapshot of the client's routing information for a group.
 *
 * @author huangli
 */
public final class GroupInfo {
    public final int groupId;
    public final List<RaftNode> servers;
    public final RaftNode leader;
    // Best-effort cache of a node that was ready for local reads.
    public final RaftNode readServer;

    final GroupState state;
    final GroupState.LeaderRoute route;
    final GroupState.Server readCache;

    GroupInfo(GroupState state, List<RaftNode> servers, GroupState.LeaderRoute route, GroupState.Server readCache) {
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

    /** Membership changes preserve the group instance, removal and re-creation do not. */
    public boolean sameGroup(GroupInfo other) {
        return state == other.state;
    }

    public boolean contains(RaftNode node) {
        return servers.contains(node);
    }

    public RaftNode findNode(int nodeId) {
        for (int i = 0, size = servers.size(); i < size; i++) {
            RaftNode node = servers.get(i);
            if (node.nodeId == nodeId) {
                return node;
            }
        }
        return null;
    }
}
