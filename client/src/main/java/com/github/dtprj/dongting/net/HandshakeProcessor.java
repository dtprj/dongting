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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.util.UUID;

/**
 * @author huangli
 */
class HandshakeProcessor extends ReqProcessor<HandshakeBody> {
    private static final DtLog log = DtLogs.getLogger(HandshakeProcessor.class);

    protected final NioServerConfig config;

    public HandshakeProcessor(NioServerConfig config) {
        this.config = config;
    }

    @Override
    public DecoderCallback<HandshakeBody> createDecoderCallback(int command, DecodeContext context) {
        return context.toDecoderCallback(new HandshakeBody());
    }

    @Override
    public WritePacket process(ReadPacket<HandshakeBody> packet, ReqContext reqContext) throws Exception {
        DtChannelImpl dtc = (DtChannelImpl) reqContext.getDtChannel();
        if (dtc.handshake) {
            log.warn("handshake already done: {}", dtc.getChannel());
            packet.clean();
            return null;
        }

        HandshakeBody reqBody = packet.getBody();
        if (reqBody == null || reqBody.processInfo == null ||
                (reqBody.processInfo.uuid1 == 0 && reqBody.processInfo.uuid2 == 0)) {
            log.warn("handshake failed, invalid req from {}", dtc.getChannel());
            packet.clean();
            dtc.workerStatus.worker.close(dtc, null);
            return null;
        }

        HandshakeBody hb = new HandshakeBody();
        hb.majorVersion = DtUtil.RPC_MAJOR_VER;
        hb.minorVersion = DtUtil.RPC_MINOR_VER;

        dtc.remoteUuid = new UUID(reqBody.processInfo.uuid1, reqBody.processInfo.uuid2);

        if (config.serverHint) {
            hb.config = buildServerHint();
        }

        SimpleWritePacket p = new SimpleWritePacket(hb);
        p.respCode = CmdCodes.SUCCESS;

        dtc.workerStatus.worker.finishHandshake(dtc);
        DtChannel old = ((NioServer) dtc.getOwner()).getClients().put(dtc.remoteUuid, dtc);
        if (old != null && old != dtc) {
            DtChannelImpl oldDtc = (DtChannelImpl) old;
            log.info("client re-connected, close stale channel: old={}, new={}", oldDtc, dtc);
            NioWorker oldWorker = oldDtc.workerStatus.worker;
            Runnable closeTask = () -> oldWorker.close(oldDtc, null);
            if (Thread.currentThread() == oldWorker.thread) {
                oldWorker.deferInIoThread(closeTask);
            } else {
                oldWorker.doInIoThread(closeTask);
            }
        }

        return p;
    }

    protected ConfigBody buildServerHint() {
        ConfigBody cb = new ConfigBody();
        cb.maxPacketSize = config.maxPacketSize;
        cb.maxBodySize = config.maxBodySize;
        cb.maxOutPending = config.maxInRequests >>> 3;
        cb.maxOutPendingBytes = config.maxInBytes >>> 3;
        return cb;
    }

}
