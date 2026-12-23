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

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Test fixture that intercepts status queries and rpc sends.
 *
 * @author huangli
 */
class TestRaftClient extends RaftClient {
    List<CompletableFuture<QueryStatusResp>> queryResponses = new ArrayList<>();
    int queryCount;
    Peer lastSendPeer;
    RpcCallback<?> lastSendCallback;
    volatile int sendCount;

    TestRaftClient() {
        super(new RaftClientConfig(), createNioClientConfig());
    }

    private static NioClientConfig createNioClientConfig() {
        NioClientConfig config = new NioClientConfig("TestRaftClient");
        // Set to 0 to make acquirePermit return false immediately (no blocking)
        config.maxOutRequests = 0;
        config.maxOutBytes = 0;
        return config;
    }

    @Override
    protected void sendStatusQuery(RaftNode node, int groupId, DtTime timeout, RpcCallback<QueryStatusResp> callback) {
        int idx = queryCount++;
        CompletableFuture<QueryStatusResp> resp;
        if (idx < queryResponses.size()) {
            resp = queryResponses.get(idx);
            if (resp == null) {
                // null marker means throw synchronous exception
                throw new RaftException("sync query error for node " + node.nodeId);
            }
        } else {
            QueryStatusResp ready = RaftClientTestBase.createStatusResp(groupId, 2);
            ready.setReadyForLocalRead(true);
            resp = CompletableFuture.completedFuture(ready);
        }
        resp.whenComplete((status, ex) -> {
            if (ex != null) {
                callback.call(null, ex);
            } else {
                ReadPacket<QueryStatusResp> packet = new ReadPacket<>();
                packet.setBody(status);
                callback.call(packet, null);
            }
        });
    }

    @Override
    protected <T> void sendRpcToPeer(Peer peer, WritePacket request,
                                     DecoderCallbackCreator<T> decoder,
                                     DtTime timeout, RpcCallback<T> callback) {
        lastSendPeer = peer;
        lastSendCallback = callback;
        sendCount++;
    }

    @SuppressWarnings("unchecked")
    <T> void completeLastSend(ReadPacket<T> result) {
        ((RpcCallback<T>) lastSendCallback).call(result, null);
    }

    <T> void failLastSend(Throwable ex) {
        lastSendCallback.call(null, ex);
    }
}
