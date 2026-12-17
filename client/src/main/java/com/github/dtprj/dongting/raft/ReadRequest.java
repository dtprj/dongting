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
import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcCallback;

import static java.util.Objects.requireNonNull;

final class ReadRequest<T extends ReadServerResp> extends EncodableBodyWritePacket implements RpcCallback<T>, Runnable {
    private final RaftClient client;
    private final DecoderCallbackCreator<T> decoder;
    private final DtTime deadline;
    private final FutureCallback<T> callback;
    private final boolean callbackInBiz;
    private boolean ownsPermit;
    private boolean afterLookup;
    private GroupInfo group;
    private T callbackResult;
    private Throwable callbackEx;

    ReadRequest(RaftClient client, int command, Encodable body, DecoderCallbackCreator<T> decoder,
                DtTime deadline, FutureCallback<T> callback, boolean callbackInBiz) {
        super(command, body);
        this.client = client;
        this.decoder = requireNonNull(decoder);
        this.deadline = requireNonNull(deadline);
        this.callback = requireNonNull(callback);
        this.callbackInBiz = callbackInBiz;
    }

    void start(Integer groupId) {
        try {
            ownsPermit = client.nioClient.acquirePermit(this, deadline);
            GroupInfo current = client.groupInfoManager.getGroup(groupId);
            if (current == null) {
                throw new NoSuchGroupException(groupId);
            }
            if (client.groupInfoManager.getCachedReadServer(current) != null) {
                send(current);
            } else {
                select(current);
            }
        } catch (Throwable e) {
            if (e instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            failBeforeSend(e);
        }
    }

    private void select(GroupInfo current) {
        afterLookup = true;
        client.groupInfoManager.findReadServer(current, null, deadline, this::onSelected);
    }

    private void onSelected(GroupInfo selected, Throwable ex) {
        if (ex != null) {
            failBeforeSend(ex);
            return;
        }
        try {
            if (deadline.isTimeout()) {
                throw new NetTimeoutException("timeout selecting read replica for group " + selected.groupId);
            }
            GroupInfo current = client.groupInfoManager.currentGroup(selected);
            if (current == null) {
                throw new NoSuchGroupException(selected.groupId);
            }
            if (!current.sameMembership(selected) && !current.contains(selected.readServer)) {
                select(current);
            } else {
                send(selected);
            }
        } catch (Throwable e) {
            failBeforeSend(e);
        }
    }

    private void send(GroupInfo target) {
        group = target;
        client.sendRpcToPeer(target.readServer.peer, this, decoder, deadline, this);
    }

    private void failBeforeSend(Throwable ex) {
        clean();
        finish(null, ex);
    }

    @Override
    public void call(ReadPacket<T> result, Throwable ex) {
        T resp = ex == null ? result.getBody() : null;
        try {
            if (resp != null && resp.isReadyForLocalRead()) {
                client.groupInfoManager.refreshReadServer(group, group.readServer);
            } else if (ex == null || RaftClient.shouldMarkServerFailed(ex, afterLookup)) {
                client.groupInfoManager.markReadServerFailed(group, group.readServer);
            }
        } finally {
            finish(resp, ex);
        }
    }

    private void finish(T result, Throwable ex) {
        if (ownsPermit) {
            client.nioClient.releasePermit(this);
        }
        if (callbackInBiz) {
            group = null;
            callbackResult = result;
            callbackEx = ex;
            client.executeInBizExecutor(this);
        } else {
            FutureCallback.callResult(callback, result, ex);
        }
    }

    @Override
    public void run() {
        T result = callbackResult;
        Throwable ex = callbackEx;
        callbackResult = null;
        callbackEx = null;
        FutureCallback.callResult(callback, result, ex);
    }
}
