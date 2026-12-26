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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

/**
 * @author huangli
 */
class ReqContextImpl extends PacketInfo implements ReqContext, Runnable {
    private static final DtLog log = DtLogs.getLogger(ReqContextImpl.class);

    private final ReadPacket<?> req;
    private final ReqProcessor<?> processor;
    private final int reqPacketSize;
    private final boolean reqFlowControl;

    ReqContextImpl(DtChannelImpl dtc, ReadPacket<?> req, DtTime timeout, ReqProcessor<?> processor,
                   int reqPacketSize, boolean reqFlowControl) {
        super(dtc, null, timeout);
        this.req = req;
        this.processor = processor;
        this.reqPacketSize = reqPacketSize;
        this.reqFlowControl = reqFlowControl;
    }

    @Override
    public DtTime getTimeout() {
        return timeout;
    }

    @Override
    public DtChannel getDtChannel() {
        return dtc;
    }

    @Override
    public void writeRespInBizThreads(WritePacket resp) {
        if (!trySetResp(resp)) {
            throw new IllegalStateException("the response has been written");
        }
        enqueueResp();
    }

    private boolean trySetResp(WritePacket resp) {
        // This context is the queue entry. Never replace its packet after submission.
        if (packet != null) {
            return false;
        }
        resp.seq = req.seq;
        resp.command = req.command;
        resp.packetType = PacketType.TYPE_RESP;
        packet = resp;
        return true;
    }

    private void enqueueResp() {
        NioWorker worker = dtc.workerStatus.worker;
        if (Thread.currentThread() == worker.thread) {
            dtc.subQueue.enqueue(this);
            worker.markWakeupInIoThread();
        } else if (dtc.isClosed()) {
            packet.clean();
        } else {
            worker.writeReqInBizThreads(this);
        }
    }

    @Override
    public void run() {
        process(null);
    }

    void process(Timestamp roundTime) {
        WritePacket resp = null;
        @SuppressWarnings("rawtypes") ReadPacket req = this.req;
        try {
            if (DtChannelImpl.timeout(req, this, roundTime)) {
                req.clean();
                return;
            }
            //noinspection unchecked
            resp = processor.process(req, this);
        } catch (NetCodeException e) {
            log.warn("ReqProcessor.process fail, command={}, code={}, msg={}", req.command, e.getCode(), e.getMessage());
            if (packet == null && req.packetType == PacketType.TYPE_REQ) {
                resp = new EmptyBodyRespPacket(e.getCode(), e);
            }
        } catch (Throwable e) {
            log.warn("ReqProcessor.process fail, command={}", req.command, e);
            if (packet == null && req.packetType == PacketType.TYPE_REQ) {
                resp = roundTime == null ? new EmptyBodyRespPacket(CmdCodes.SYS_ERROR, e)
                        : new EmptyBodyRespPacket(CmdCodes.SYS_ERROR, e.toString());
            }
        } finally {
            if (reqFlowControl) {
                dtc.releasePending(reqPacketSize);
            }
        }
        if (resp != null) {
            if (!trySetResp(resp)) {
                log.error("processor returned a response after writing one, command={}, seq={}", req.command, req.seq);
                if (resp != packet) {
                    resp.clean();
                }
            } else if (roundTime != null) {
                dtc.subQueue.enqueue(this);
            } else {
                enqueueResp();
            }
        }
    }
}
