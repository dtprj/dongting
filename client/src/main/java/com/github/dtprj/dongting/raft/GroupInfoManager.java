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

import com.github.dtprj.dongting.net.NetException;

import java.util.concurrent.CompletableFuture;

/** Manages the raft groups configured on this client. */
public interface GroupInfoManager {

    /** The caller must never reuse a groupId for different data on the same RaftClient, even after removal. */
    void addOrUpdateGroup(int groupId, int[] serverIds) throws NetException;

    void removeGroup(int groupId);

    /** Returns the cached group information, or null if the group is not configured. */
    GroupInfo getGroup(Integer groupId);

    /**
     * Refreshes the leader and returns the group snapshot containing it. Concurrent calls share
     * the probe, not the returned future. Asynchronous results are delivered on the biz executor.
     */
    CompletableFuture<GroupInfo> fetchLeader(int groupId);

    /**
     * Probes group members and caches a server ready for local reads. A pending lookup follows
     * membership changes and returns the selected snapshot. Fails if no member is ready.
     * Concurrent callers get independent futures delivered on the biz executor.
     */
    CompletableFuture<GroupInfo> fetchReadServer(int groupId);
}
