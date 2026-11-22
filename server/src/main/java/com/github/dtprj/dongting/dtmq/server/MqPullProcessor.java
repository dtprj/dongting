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
package com.github.dtprj.dongting.dtmq.server;

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.WorkerThread;
import com.github.dtprj.dongting.raft.impl.RaftCancelException;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.rpc.RaftSequenceProcessor;
import com.github.dtprj.dongting.raft.rpc.ReqInfoEx;
import com.github.dtprj.dongting.raft.server.RaftServer;
import com.github.dtprj.dongting.raft.server.ReqInfo;

import java.util.Arrays;
import java.util.concurrent.RejectedExecutionException;

/**
 * MqPullReq owns no resources, so its request frame does not need cleaning.
 *
 * @author huangli
 */
final class MqPullProcessor extends RaftSequenceProcessor<MqPullReq> {
    MqPullProcessor(RaftServer raftServer) {
        super(raftServer, true, false);
    }

    @Override
    public DecoderCallback<MqPullReq> createDecoderCallback(int cmd, DecodeContext context) {
        return context.toDecoderCallback(new MqPullReqCallback());
    }

    @Override
    protected int getGroupId(MqPullReq body) {
        return body.groupId;
    }

    /** Run in io thread. Returns true when the request is handled here and ownership is transferred. */
    @Override
    protected boolean preProcess(ReqInfoEx<MqPullReq> reqInfo) {
        String error = checkRequest(reqInfo.reqFrame.getBody());
        if (error != null) {
            reqInfo.reqContext.writeRespInBizThreads(new EmptyBodyRespPacket(CmdCodes.CLIENT_ERROR, error));
            return true;
        }
        return !leaseCheck(reqInfo);
    }

    private static String checkRequest(MqPullReq req) {
        long[] queueIds = req.queueIds;
        long[] fromSeqs = req.fromSeqs;
        if (queueIds.length == 0 || queueIds.length != fromSeqs.length) {
            return "queueIds and fromSeqs must have the same nonzero length";
        }
        if (req.limit <= 0) {
            return "limit : " + req.limit + " (expected: > 0)";
        }
        if (req.bytesLimit <= 0) {
            return "bytesLimit : " + req.bytesLimit + " (expected: > 0)";
        }
        if (req.waitMillis < 0 || req.waitMillis > Long.MAX_VALUE / 1_000_000) {
            return "invalid waitMillis: " + req.waitMillis;
        }
        int len = queueIds.length;
        if (len <= 16) {
            for (int i = 1; i < len; i++) {
                for (int j = 0; j < i; j++) {
                    if (queueIds[j] == queueIds[i]) {
                        return "duplicate queueId: " + queueIds[i];
                    }
                }
            }
        } else {
            long[] ids = queueIds.clone();
            Arrays.sort(ids);
            for (int i = 1; i < len; i++) {
                if (ids[i] == ids[i - 1]) {
                    return "duplicate queueId: " + ids[i];
                }
            }
        }
        for (int i = 0; i < len; i++) {
            if (queueIds[i] <= 0) {
                return "queueId must be positive: " + queueIds[i];
            }
            if (fromSeqs[i] < 0) {
                return "negative fromSeq: " + fromSeqs[i];
            }
        }
        return null;
    }

    // run in raft thread
    @Override
    protected FiberFrame<Void> processInFiberGroup(ReqInfoEx<MqPullReq> reqInfo) {
        startPull(reqInfo, true);
        return FiberFrame.voidCompletedFrame();
    }

    // run in io thread, or in raft thread when the group ready future completes.
    // returns true if the lease is valid; false means the request ownership is kept by this method
    private boolean leaseCheck(ReqInfoEx<MqPullReq> reqInfo) {
        RaftGroupImpl group = reqInfo.raftGroup;
        // the group ready callback may run in io thread if the future is already done
        Thread t = Thread.currentThread();
        Timestamp ts = t == group.fiberGroup.thread ? group.raftStatus.ts : ((WorkerThread) t).ts;
        try {
            if (group.isLeaseReadValid(ts, reqInfo.reqContext.getTimeout())) {
                return true;
            }
            group.addGroupReadyListener(reqInfo.reqContext.getTimeout()).whenComplete((v, ex) -> {
                if (ex == null) {
                    // follower also completes the ready future, so re-check lease here.
                    // the callback may run in io thread, so dispatch to the raft group
                    if (leaseCheck(reqInfo)) {
                        startPull(reqInfo, false);
                    }
                } else {
                    writeErrorResp(reqInfo, ex);
                }
            });
        } catch (Exception e) {
            writeErrorResp(reqInfo, e);
        }
        return false;
    }

    private void startPull(ReqInfoEx<MqPullReq> reqInfo, boolean inRaftThread) {
        FiberGroup fg = reqInfo.raftGroup.fiberGroup;
        if (!inRaftThread) {
            try {
                fg.getExecutor().execute(() -> startPull(reqInfo, true));
            } catch (RejectedExecutionException e) {
                reqInfo.reqContext.writeRespInBizThreads(createStoppedResp(reqInfo.raftGroup.getGroupId()));
            }
            return;
        }
        DtMQ mq = MqServerUtil.getStateMachine(reqInfo);
        DtChannel channel = reqInfo.reqContext.getDtChannel();
        if (mq == null || (channel != null && !channel.getChannel().isOpen())) {
            return;
        }
        MqPullRespPacket resp;
        try {
            resp = mq.pull(reqInfo);
        } catch (Throwable e) {
            completePull(reqInfo, null, e);
            return;
        }
        if (resp != null) {
            completePull(reqInfo, resp, null);
        }
    }

    static void completePull(ReqInfo<MqPullReq> reqInfo, MqPullRespPacket resp, Throwable ex) {
        if (ex == null) {
            resp.respCode = CmdCodes.SUCCESS;
            try {
                reqInfo.reqContext.writeRespInBizThreads(resp);
            } catch (Throwable e) {
                resp.clean();
                throw e;
            }
        } else {
            DtChannel channel = reqInfo.reqContext.getDtChannel();
            if (channel != null && !channel.getChannel().isOpen()) {
                return;
            }
            if (ex instanceof RaftCancelException) {
                reqInfo.reqContext.writeRespInBizThreads(
                        new EmptyBodyRespPacket(CmdCodes.STOPPING, "mq pull cancelled"));
            } else {
                writeErrorResp(reqInfo, ex);
            }
        }
    }
}
