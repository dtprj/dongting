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
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.impl.RaftCancelException;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftShareStatus;
import com.github.dtprj.dongting.raft.rpc.RaftSequenceProcessor;
import com.github.dtprj.dongting.raft.rpc.ReqInfoEx;
import com.github.dtprj.dongting.raft.server.RaftServer;
import com.github.dtprj.dongting.raft.server.ReqInfo;

import java.util.concurrent.RejectedExecutionException;

/**
 * MqPullReq owns no resources, so its request frame does not need cleaning.
 *
 * @author huangli
 */
final class MqPullProcessor extends RaftSequenceProcessor<MqPullReq> {
    MqPullProcessor(RaftServer raftServer) {
        super(raftServer, DtMQ.class, true, false);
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
        MqPullReq req = reqInfo.reqFrame.getBody();
        String error = checkRequest(req);
        if (error != null) {
            reqInfo.reqContext.writeRespInBizThreads(new EmptyBodyRespPacket(CmdCodes.CLIENT_ERROR, error));
            return true;
        }
        return !readyCheck(reqInfo);
    }

    private static String checkRequest(MqPullReq req) {
        if (req.queueId <= 0) {
            return "queueId must be positive: " + req.queueId;
        }
        if (req.fromSeq < 0) {
            return "negative fromSeq: " + req.fromSeq;
        }
        if (req.limit <= 0) {
            return "limit : " + req.limit + " (expected: > 0)";
        }
        if (req.bytesLimit <= 0) {
            return "bytesLimit : " + req.bytesLimit + " (expected: > 0)";
        }
        if (req.waitMillis < 0) {
            return "invalid waitMillis: " + req.waitMillis;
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
    // returns true if the request can be served now; false means the request ownership is kept by this method
    private boolean readyCheck(ReqInfoEx<MqPullReq> reqInfo) {
        RaftGroupImpl group = reqInfo.raftGroup;
        try {
            RaftShareStatus ss = group.raftStatus.getShareStatus();
            boolean leaderOnly = reqInfo.reqFrame.getBody().leaderOnly;
            if (leaderOnly && ss.role != RaftRole.leader) {
                reqInfo.reqContext.writeRespInBizThreads(
                        createNotLeaderResp(ss.currentLeaderId, true, "not raft leader"));
                return false;
            }
            if (!ss.groupReady) {
                // follower also completes the ready future, so re-check here.
                // the callback may run in io thread, so dispatch to the raft group
                group.addGroupReadyListener(reqInfo.reqContext.getTimeout()).whenComplete((v, ex) -> {
                    if (ex == null) {
                        if (readyCheck(reqInfo)) {
                            startPull(reqInfo, false);
                        }
                    } else {
                        writeErrorResp(reqInfo, ex);
                    }
                });
                return false;
            }
            if (leaderOnly) {
                // the group ready callback may run in io thread if the future is already done
                Thread t = Thread.currentThread();
                Timestamp ts = t == group.fiberGroup.thread ? group.raftStatus.ts : ((WorkerThread) t).ts;
                long restMillis = group.leaseRestMillis(ts, ss);
                if (restMillis <= 0) {
                    reqInfo.reqContext.writeRespInBizThreads(
                            createNotLeaderResp(-1, true, "lease expired for " + (-restMillis) + "ms"));
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            writeErrorResp(reqInfo, e);
            return false;
        }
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
        DtChannel channel = reqInfo.reqContext.getDtChannel();
        if (channel != null && !channel.getChannel().isOpen()) {
            return;
        }
        DtMQ mq = (DtMQ) reqInfo.raftGroup.getStateMachine();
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

    static EmptyBodyRespPacket createCancelledResp() {
        return createGroupStopResp("mq pull cancelled", true);
    }

    static void completePull(ReqInfo<MqPullReq> reqInfo, WritePacket resp, Throwable ex) {
        if (ex == null) {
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
            // cancellation exceptions now only come from raftLog.read's cancelIndicator during disk reads
            if (ex instanceof RaftCancelException) {
                reqInfo.reqContext.writeRespInBizThreads(createCancelledResp());
            } else {
                writeErrorResp(reqInfo, ex);
            }
        }
    }
}
