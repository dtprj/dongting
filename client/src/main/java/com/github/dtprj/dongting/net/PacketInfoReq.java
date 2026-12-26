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
package com.github.dtprj.dongting.net;

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.FutureCallback;

/**
 * @author huangli
 */
final class PacketInfoReq extends PacketInfo implements Runnable {

    private static final byte NEW = 0;
    private static final byte PENDING = 1;
    private static final byte DEFERRED = 2;
    private static final byte FINISHED = 3;

    PacketInfoReq nextInChannel;
    PacketInfoReq prevInChannel;

    TimeoutBucket timeoutBucket;
    PacketInfoReq timeoutNext;
    PacketInfoReq timeoutPrev;

    private final NioNet owner;
    private final boolean releasePermit;
    final Peer peer;
    final RpcCallback<?> callback;
    final DecoderCallbackCreator<?> respDecoderCallback;
    private byte state = NEW;
    private ReadPacket<?> callbackResult;
    private Throwable callbackException;

    public <T> PacketInfoReq(NioNet owner, Peer peer, DtChannelImpl dtc, WritePacket packet,
                             DtTime timeout, RpcCallback<T> callback, DecoderCallbackCreator<T> respDecoderCallback,
                             boolean releasePermit) {
        super(dtc, packet, timeout);
        if (peer != null && dtc != null) {
            throw new IllegalArgumentException();
        }
        this.owner = owner;
        this.releasePermit = releasePermit;
        this.peer = peer;
        this.callback = callback;
        this.respDecoderCallback = respDecoderCallback;
    }

    void markPending(long order) {
        perfTimeOrAddOrder = order;
        state = PENDING;
    }

    void callSuccess(ReadPacket<?> resp) {
        complete(resp, null);
    }

    void callFail(Throwable ex) {
        complete(null, ex);
    }

    private void complete(ReadPacket<?> resp, Throwable ex) {
        // A partially encoded request can also be failed by the send queue on close.
        if (state >= DEFERRED) {
            return;
        }
        if (resp != null && resp.respCode != CmdCodes.SUCCESS) {
            callbackException = new NetCodeException(resp.respCode, resp.msg, resp.extra);
            resp.clean();
        } else {
            callbackResult = resp;
            callbackException = ex;
        }
        if (state == PENDING && !dtc.subQueue.isWritten(this)) {
            state = DEFERRED;
            dtc.subQueue.deferRpc(this);
        } else {
            finishRpc();
        }
    }

    void finishRpc() {
        state = FINISHED;
        if (releasePermit) {
            owner.releasePermit(packet);
        }
        dispatchCallback();
    }

    private void dispatchCallback() {
        Thread current = Thread.currentThread();
        if (current instanceof WorkerThread) {
            ((WorkerThread) current).worker.deferInIoThread(this);
        } else {
            run();
        }
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void run() {
        ReadPacket result = callbackResult;
        Throwable ex = callbackException;
        callbackResult = null;
        callbackException = null;
        if (ex == null) {
            FutureCallback.callSuccess(callback, result);
        } else {
            FutureCallback.callFail(callback, ex);
        }
    }
}
