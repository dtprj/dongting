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
package com.github.dtprj.dongting.dtkv.server;

import com.github.dtprj.dongting.buf.Buffers;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.common.DtThread;
import com.github.dtprj.dongting.common.Pair;
import com.github.dtprj.dongting.common.PerfCallback;
import com.github.dtprj.dongting.common.PerfConsts;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvReq;
import com.github.dtprj.dongting.dtkv.KvResp;
import com.github.dtprj.dongting.dtkv.KvResult;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.server.RaftCallback;
import com.github.dtprj.dongting.raft.server.RaftProcessor;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.server.RaftServer;
import com.github.dtprj.dongting.raft.server.ReqInfo;
import com.github.dtprj.dongting.raft.store.LogHeader;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * @author huangli
 */
final class KvProcessor extends RaftProcessor<KvReq> {
    private final PerfCallback perfCallback;

    public KvProcessor(RaftServer raftServer, PerfCallback perfCallback) {
        super(raftServer, DtKV.class, true, false);
        Objects.requireNonNull(perfCallback);
        this.perfCallback = perfCallback;
    }

    @Override
    public DecoderCallback<KvReq> createDecoderCallback(int cmd, DecodeContext context) {
        return context.toDecoderCallback(new KvReq.KvReqCallback());
    }

    @Override
    protected int getGroupId(KvReq body) {
        return body.groupId;
    }

    /**
     * run in io thread.
     */
    @Override
    protected WritePacket doProcess(ReqInfo<KvReq> reqInfo) {
        ReadPacket<KvReq> frame = reqInfo.reqFrame;
        KvReq req = frame.getBody();
        try {
            // use uuid initialized in handshake
            req.ownerUuid = reqInfo.reqContext.getDtChannel().getRemoteUuid();

            switch (frame.command) {
                case Commands.DTKV_PUT:
                    submitWriteTask(reqInfo, DtKV.BIZ_TYPE_PUT, req);
                    break;
                case Commands.DTKV_REMOVE:
                    submitWriteTask(reqInfo, DtKV.BIZ_TYPE_REMOVE, req);
                    break;
                case Commands.DTKV_MKDIR:
                    submitWriteTask(reqInfo, DtKV.BIZ_TYPE_MKDIR, req);
                    break;
                case Commands.DTKV_BATCH_PUT:
                    checkBatchAndSubmit(reqInfo, DtKV.BIZ_TYPE_BATCH_PUT, req);
                    break;
                case Commands.DTKV_BATCH_REMOVE:
                    checkBatchAndSubmit(reqInfo, DtKV.BIZ_TYPE_BATCH_REMOVE, req);
                    break;
                case Commands.DTKV_CAS:
                    submitWriteTask(reqInfo, DtKV.BIZ_TYPE_CAS, req);
                    break;
                case Commands.DTKV_PUT_TEMP_NODE:
                    checkTtlAndSubmit(reqInfo, DtKV.BIZ_TYPE_PUT_TEMP_NODE, req);
                    break;
                case Commands.DTKV_MAKE_TEMP_DIR:
                    checkTtlAndSubmit(reqInfo, DtKV.BIZ_MK_TEMP_DIR, req);
                    break;
                case Commands.DTKV_UPDATE_TTL:
                    checkTtlAndSubmit(reqInfo, DtKV.BIZ_TYPE_UPDATE_TTL, req);
                    break;
                case Commands.DTKV_TRY_LOCK:
                    checkLockAndSubmit(reqInfo, DtKV.BIZ_TYPE_TRY_LOCK, req);
                    break;
                case Commands.DTKV_UNLOCK:
                    checkLockAndSubmit(reqInfo, DtKV.BIZ_TYPE_UNLOCK, req);
                    break;
                case Commands.DTKV_RENEW_LOCK:
                    checkLockAndSubmit(reqInfo, DtKV.BIZ_TYPE_RENEW_LOCK, req);
                    break;
                default:
                    throw new RaftException("unknown command: " + frame.command);
            }
        } catch (Exception e) {
            writeErrorResp(reqInfo, e);
        }
        return null;
    }

    private void checkBatchAndSubmit(ReqInfo<KvReq> reqInfo, int bizType, KvReq req) {
        if (req.keys != null && req.keys.size() > KvClientConfig.MAX_BATCH_ITEMS) {
            EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.SUCCESS);
            p.bizCode = KvCodes.ITEM_COUNT_OUT_OF_RANGE;
            reqInfo.reqContext.writeRespInBizThreads(p);
        } else {
            submitWriteTask(reqInfo, bizType, req);
        }
    }

    private void checkLockAndSubmit(ReqInfo<KvReq> reqInfo, int bizType, KvReq req) {
        boolean tryLock = bizType == DtKV.BIZ_TYPE_TRY_LOCK;
        if (!KvImpl.validLockValue(req.value, tryLock)) {
            EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.SUCCESS, "invalid lock value");
            p.bizCode = KvCodes.INVALID_VALUE;
            reqInfo.reqContext.writeRespInBizThreads(p);
        } else if (tryLock) {
            checkTtlAndSubmit(reqInfo, bizType, req);
        } else {
            submitWriteTask(reqInfo, bizType, req);
        }
    }

    private void checkTtlAndSubmit(ReqInfo<KvReq> reqInfo, int bizType, KvReq req) {
        String errorMsg = KvImpl.checkTtl(req.ttlMillis, bizType == DtKV.BIZ_TYPE_TRY_LOCK ? req.value : null);
        if (errorMsg != null) {
            EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.SUCCESS, errorMsg);
            p.bizCode = KvCodes.INVALID_TTL;
            reqInfo.reqContext.writeRespInBizThreads(p);
        } else {
            submitWriteTask(reqInfo, bizType, req);
        }
    }

    private void submitWriteTask(ReqInfo<KvReq> reqInfo, int bizType, KvReq req) {
        Buffers buffers = DtThread.currentDtThread().buffers;
        RaftReqData reqData = RaftReqData.build(buffers, LogHeader.TYPE_NORMAL, bizType, req);
        KvRaftTask kvRaftTask = new KvRaftTask(reqInfo, reqData, req);
        reqInfo.raftGroup.submitLinearTask(kvRaftTask);
    }

    private class KvRaftTask extends RaftTask implements RaftCallback {

        private ReqInfo<KvReq> reqInfo;
        private final long startTime;

        private KvRaftTask(ReqInfo<KvReq> reqInfo, RaftReqData reqData, KvReq req) {
            super(reqData, null, req, reqInfo.reqContext.getTimeout(), false, null);
            this.reqInfo = reqInfo;
            this.callback = this;
            this.startTime = perfCallback.takeTime(PerfConsts.DTKV_LINEARIZABLE_OP);
        }

        @Override
        public void success(long raftIndex, Object result) {
            try {
                WritePacket resp;
                switch (reqInfo.reqFrame.command) {
                    case Commands.DTKV_PUT:
                    case Commands.DTKV_REMOVE:
                    case Commands.DTKV_MKDIR:
                    case Commands.DTKV_CAS:
                    case Commands.DTKV_PUT_TEMP_NODE:
                    case Commands.DTKV_MAKE_TEMP_DIR:
                    case Commands.DTKV_UPDATE_TTL:
                    case Commands.DTKV_RENEW_LOCK:
                    case Commands.DTKV_TRY_LOCK: {
                        KvResult r = (KvResult) result;
                        resp = new EncodableBodyWritePacket(new KvResp(raftIndex, Collections.singletonList(r)));
                        resp.respCode = CmdCodes.SUCCESS;
                        resp.bizCode = r.getBizCode();
                        break;
                    }
                    case Commands.DTKV_BATCH_PUT:
                    case Commands.DTKV_BATCH_REMOVE: {
                        //noinspection unchecked
                        Pair<Integer, List<KvResult>> p = (Pair<Integer, List<KvResult>>) result;
                        List<KvResult> results = p.getLeft() == KvCodes.SUCCESS ?
                                new ArrayList<>(p.getRight()) : Collections.emptyList();
                        resp = new EncodableBodyWritePacket(new KvResp(raftIndex, results));
                        resp.respCode = CmdCodes.SUCCESS;
                        resp.bizCode = p.getLeft();
                        break;
                    }
                    case Commands.DTKV_UNLOCK: {
                        KvResult ri = (KvResult) result;

                        // send response first
                        resp = new EncodableBodyWritePacket(new KvResp(raftIndex, Collections.singletonList(ri)));
                        resp.respCode = CmdCodes.SUCCESS;
                        resp.bizCode = ri.getBizCode();
                        reqInfo.reqContext.writeRespInBizThreads(resp);

                        // notify the new lock owner if any
                        if (ri instanceof KvImpl.KvResultWithNewOwnerInfo) {
                            KvServerUtil.notifyNewLockOwner(reqInfo.raftGroup, (KvImpl.KvResultWithNewOwnerInfo) ri);
                        }

                        return; // the response is sent, so here use return
                    }
                    default:
                        throw new RaftException("unknown command: " + reqInfo.reqFrame.command);
                }
                reqInfo.reqContext.writeRespInBizThreads(resp);
            } finally {
                perfCallback.fireTime(PerfConsts.DTKV_LINEARIZABLE_OP, startTime);
                reqInfo = null;
            }
        }

        @Override
        public void fail(Throwable ex) {
            try {
                writeErrorResp(reqInfo, ex);
            } finally {
                perfCallback.fireTime(PerfConsts.DTKV_LINEARIZABLE_OP, startTime);
                reqInfo = null;
            }
        }
    }

}
