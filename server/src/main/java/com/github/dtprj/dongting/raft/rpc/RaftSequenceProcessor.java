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
package com.github.dtprj.dongting.raft.rpc;

import com.github.dtprj.dongting.dtkv.KvStatusResp;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberChannel;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.impl.GroupComponents;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.server.RaftProcessor;
import com.github.dtprj.dongting.raft.server.RaftServer;
import com.github.dtprj.dongting.raft.server.ReqInfo;
import com.github.dtprj.dongting.raft.sm.StateMachine;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author huangli
 */
public abstract class RaftSequenceProcessor<T> extends RaftProcessor<T> {
    private static final DtLog log = DtLogs.getLogger(RaftSequenceProcessor.class);

    private static final AtomicInteger PROCESSOR_TYPE_ID = new AtomicInteger();

    private final int typeId = PROCESSOR_TYPE_ID.incrementAndGet();

    public RaftSequenceProcessor(RaftServer raftServer, Class<? extends StateMachine> stateMachineType,
                                 boolean enableServicePort, boolean enableReplicatePort) {
        super(raftServer, stateMachineType, enableServicePort, enableReplicatePort);
    }

    protected abstract FiberFrame<Void> processInFiberGroup(ReqInfoEx<T> reqInfo);

    /**
     * Run in io thread before the request is offered to the processor fiber, may decode body here.
     * If it throws, the request is cleaned and an error response is returned, processInFiberGroup is not called.
     * If it returns true, the request ownership is transferred to the implementation: the request is not
     * offered to the processor fiber, and reqFrame.clean() is not called.
     */
    protected boolean preProcess(@SuppressWarnings("unused") ReqInfoEx<T> reqInfo) {
        return false;
    }

    public FiberChannel<Object> registerChannel(FiberGroup fg, GroupComponents gc) {
        FiberChannel<Object> channel = fg.newChannel();
        gc.processorChannels.put(typeId, channel);
        return channel;
    }

    public void startProcessFiber(int groupId, FiberChannel<ReqInfoEx<T>> channel) {
        FiberFrame<Void> ff = new ProcessorFiberFrame(groupId, channel);
        Fiber f = new Fiber("Processor" + getClass().getSimpleName(),
                FiberGroup.currentGroup(), ff);
        f.start();
    }

    private class ProcessorFiberFrame extends FiberFrame<Void> {

        private final int groupId;
        private final FiberChannel<ReqInfoEx<T>> channel;
        private ReqInfo<T> current;

        ProcessorFiberFrame(int groupId, FiberChannel<ReqInfoEx<T>> channel) {
            this.groupId = groupId;
            this.channel = channel;
        }

        @Override
        public FrameCallResult execute(Void input) {
            current = null;
            return channel.take(true, this::resume);
        }

        private FrameCallResult resume(ReqInfoEx<T> o) {
            if (isGroupShouldStopPlain()) {
                return cleanAndExit(o);
            }
            if (o == null) {
                return Fiber.resume(null, this);
            }
            current = o;
            return Fiber.call(processInFiberGroup(o), this);
        }

        private FrameCallResult cleanAndExit(ReqInfoEx<T> o) {
            channel.markShutdown();
            if (o != null) {
                processAfterStop(o);
            }
            ArrayList<ReqInfoEx<T>> list = new ArrayList<>();
            channel.drain(list);
            for (ReqInfoEx<T> reqInfo : list) {
                processAfterStop(reqInfo);
            }
            // fiber exit here
            return Fiber.frameReturn();
        }

        @Override
        protected FrameCallResult handle(Throwable ex) {
            if (current != null) {
                log.error("uncaught exception in {}.", getClass().getSimpleName(), ex);
                EmptyBodyRespPacket resp = new EmptyBodyRespPacket(CmdCodes.SYS_ERROR, ex);
                try {
                    current.reqContext.writeRespInBizThreads(resp);
                } catch (IllegalStateException e) {
                    resp.clean();
                    log.error("failed to send processor error response", e);
                }
            }
            if (isGroupShouldStopPlain()) {
                return cleanAndExit(null);
            } else {
                log.error("restart processor fiber.");
                startProcessFiber(groupId, channel);
                return Fiber.frameReturn();
            }
        }
    }

    @Override
    protected final WritePacket doProcess(ReqInfo<T> reqInfo) {
        ReqInfoEx<T> rix = (ReqInfoEx<T>) reqInfo;
        FiberChannel<Object> c = rix.raftGroup.groupComponents.processorChannels.get(typeId);
        if (c == null) {
            // query status can reach here when group is not initialized
            reqInfo.reqFrame.clean();
            return new EmptyBodyRespPacket(CmdCodes.RAFT_GROUP_NOT_INIT,
                    "raft group not initialized: " + reqInfo.raftGroup.getGroupId());
        } else {
            try {
                if (preProcess(rix)) {
                    // ownership transferred, do not clean or offer
                    return null;
                }
            } catch (Throwable e) {
                log.error("preProcess fail, command={}", reqInfo.reqFrame.command, e);
                reqInfo.reqFrame.clean();
                return new EmptyBodyRespPacket(CmdCodes.SYS_ERROR, "preProcess fail: " + e);
            }
            if (!c.fireOffer(reqInfo)) {
                processAfterStop(reqInfo);
            }
        }
        return null;
    }

    private void processAfterStop(ReqInfo<T> reqInfo) {
        reqInfo.reqFrame.clean();
        if (isQueryStatus(reqInfo.reqFrame.command)) {
            // group is stop, fireOffer is the fence
            QueryStatusResp qsr = QueryStatusProcessor.buildQueryStatusResp(
                    raftServer.getServerConfig().nodeId, ((RaftGroupImpl) reqInfo.raftGroup).raftStatus);
            WritePacket wf;
            if (reqInfo.reqFrame.command == Commands.RAFT_QUERY_STATUS) {
                wf = new EncodableBodyWritePacket(qsr);
                wf.respCode = CmdCodes.SUCCESS;
            } else if (reqInfo.reqFrame.command == Commands.DTKV_QUERY_STATUS) {
                KvStatusResp ksr = new KvStatusResp();
                ksr.raftServerStatus = qsr;
                ksr.watchCount = -1;
                wf = new EncodableBodyWritePacket(ksr);
                wf.respCode = CmdCodes.SUCCESS;
            } else {
                wf = createStoppedResp(reqInfo.raftGroup.getGroupId());
            }
            reqInfo.reqContext.writeRespInBizThreads(wf);
        } else {
            reqInfo.reqContext.writeRespInBizThreads(createStoppedResp(reqInfo.raftGroup.getGroupId()));
            log.error("group is stopped: {}", reqInfo.raftGroup.getGroupId());
        }
    }
}
