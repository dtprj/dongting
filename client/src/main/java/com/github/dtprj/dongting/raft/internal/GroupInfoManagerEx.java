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
package com.github.dtprj.dongting.raft.internal;

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.GroupInfoManager;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.ServerEventListener;

import java.util.concurrent.Executor;
import java.util.function.BiConsumer;

/** Internal routing and control RPCs for client components. Not exported by the client module. */
public interface GroupInfoManagerEx extends GroupInfoManager {
    /** Always defers; uses the fallback executor after the IO queue closes. */
    Executor getIoExecutor();

    void addInternalServerEventListener(ServerEventListener listener);

    void removeInternalServerEventListener(ServerEventListener listener);

    RaftNode getCachedReadServer(GroupInfo group);

    void findReadServer(GroupInfo group, RaftNode failed, DtTime deadline, BiConsumer<GroupInfo, Throwable> callback);

    void refreshReadServer(GroupInfo group, RaftNode node);

    void markReadServerFailed(GroupInfo group, RaftNode node);

    <T> void sendControlRequest(RaftNode node, WritePacket request, DecoderCallbackCreator<T> decoder,
                               DtTime timeout, RpcCallback<T> callback);

    <T> void sendControlRequestToLeader(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                       DtTime timeout, RpcCallback<T> callback);
}
