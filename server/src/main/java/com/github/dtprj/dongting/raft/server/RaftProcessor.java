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
package com.github.dtprj.dongting.raft.server;

import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FlowControlException;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EmptyBodyRespPacket;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.ReqProcessor;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftExtra;
import com.github.dtprj.dongting.raft.RaftTimeoutException;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftShareStatus;
import com.github.dtprj.dongting.raft.rpc.ReqInfoEx;
import com.github.dtprj.dongting.raft.sm.StateMachine;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * @author huangli
 */
public abstract class RaftProcessor<T> extends ReqProcessor<T> {
    private static final DtLog log = DtLogs.getLogger(RaftProcessor.class);

    protected final RaftServer raftServer;
    private final Class<? extends StateMachine> stateMachineType;
    private final boolean enableServicePort;
    private final boolean enableReplicatePort;

    /** Use StateMachine.class for Raft commands that apply to all groups. */
    public RaftProcessor(RaftServer raftServer, Class<? extends StateMachine> stateMachineType,
                         boolean enableServicePort, boolean enableReplicatePort) {
        this.raftServer = raftServer;
        this.stateMachineType = Objects.requireNonNull(stateMachineType);
        this.enableServicePort = enableServicePort;
        this.enableReplicatePort = enableReplicatePort;
    }

    public final boolean supportsStateMachine(StateMachine stateMachine) {
        return stateMachineType.isInstance(stateMachine);
    }

    /**
     * body is non-null.
     */
    protected abstract int getGroupId(T body);

    public static boolean requestServicePort(ReqContext reqContext, RaftServerConfig config) {
        return reqContext.getDtChannel().getLocalPort() == config.servicePort;
    }

    public static boolean checkPort(boolean requestServicePort, boolean enableServicePort, boolean enableReplicatePort) {
        if (requestServicePort) {
            return enableServicePort;
        } else {
            return enableReplicatePort;
        }
    }

    public static WritePacket createWrongPortResp(ReadPacket<?> packet, ReqContext reqContext) {
        log.info("command not supported on this port: cmd={}, channel={}",
                packet.command, reqContext.getDtChannel());
        return new EmptyBodyRespPacket(CmdCodes.COMMAND_NOT_SUPPORT, "command not supported on this port");
    }

    /**
     * run in io thread.
     */
    @Override
    public final WritePacket process(ReadPacket<T> packet, ReqContext reqContext) {
        T body = packet.getBody();
        if (body == null) {
            log.warn("request has no body: cmd={}, channel={}", packet.command, reqContext.getDtChannel());
            return new EmptyBodyRespPacket(CmdCodes.CLIENT_ERROR, "request has no body");
        }
        boolean servicePort = requestServicePort(reqContext, raftServer.getServerConfig());
        if (!checkPort(servicePort, enableServicePort, enableReplicatePort)) {
            packet.clean();
            return createWrongPortResp(packet, reqContext);
        }
        if (servicePort) {
            if (!raftServer.isAllGroupReady()) {
                packet.clean();
                return new EmptyBodyRespPacket(CmdCodes.NOT_INIT, "raft server not ready");
            }
            if (raftServer.getStatus() > AbstractLifeCircle.STATUS_RUNNING) {
                packet.clean();
                return new EmptyBodyRespPacket(CmdCodes.STOPPING, "raft server shutdown");
            }
        }
        int groupId = getGroupId(body);
        if (groupId <= 0) {
            packet.clean();
            return new EmptyBodyRespPacket(CmdCodes.CLIENT_ERROR, "groupId must be positive");
        }
        RaftGroupImpl g = (RaftGroupImpl) raftServer.getRaftGroup(groupId);
        if (g == null) {
            packet.clean();
            log.error("raft group not found: {}", groupId);
            return new EmptyBodyRespPacket(CmdCodes.RAFT_GROUP_NOT_FOUND,
                    "raft group not found: " + groupId);
        }
        if (!supportsStateMachine(g.getStateMachine())) {
            packet.clean();
            return new EmptyBodyRespPacket(CmdCodes.CLIENT_ERROR,
                    "state machine type mismatch: groupId=" + groupId + ", command=" + packet.command);
        }
        RaftShareStatus ss = g.groupComponents.raftStatus.getShareStatus();
        if (ss.fatalError && !isQueryStatus(packet.command)) {
            packet.clean();
            return new EmptyBodyRespPacket(CmdCodes.RAFT_GROUP_ERROR,
                    "raft group in error status: " + groupId);
        }
        if (!ss.initFinished && !isQueryStatus(packet.command)) {
            // raft query status can be processed when not initialized
            packet.clean();
            return new EmptyBodyRespPacket(CmdCodes.RAFT_GROUP_NOT_INIT,
                    "raft group not initialized: " + groupId);
        }

        if (ss.shouldStop && !isQueryStatus(packet.command)) {
            packet.clean();
            return createStoppedResp(groupId);
        }
        // release in subclass
        return doProcess(new ReqInfoEx<>(packet, reqContext, g));
    }

    protected boolean isQueryStatus(int cmd) {
        return cmd == Commands.RAFT_QUERY_STATUS || cmd == Commands.DTKV_QUERY_STATUS;
    }

    protected abstract WritePacket doProcess(ReqInfo<T> reqInfo);

    protected static void writeErrorResp(ReqInfo<?> reqInfo, Throwable ex) {
        Throwable root = DtUtil.rootCause(ex);
        if (root instanceof RaftTimeoutException) {
            ReadPacket<?> reqFrame = reqInfo.reqFrame;
            log.warn("raft operation timeout: command={}, seq={}", reqFrame.command, reqFrame.seq);
            return;
        }
        int code;
        byte[] extra = null;
        if (root instanceof FlowControlException) {
            code = CmdCodes.FLOW_CONTROL;
        } else if (root instanceof NotLeaderException) {
            code = CmdCodes.NOT_RAFT_LEADER;
            NotLeaderException nle = (NotLeaderException) root;
            extra = notLeaderExtra(nle.getCurrentLeaderId(), nle.isRetryable());
        } else if (root instanceof GroupStopException) {
            code = CmdCodes.RAFT_GROUP_STOPPED;
            extra = groupStopExtra(((GroupStopException) root).isRetryable());
        } else if (root instanceof NetCodeException) {
            NetCodeException nce = (NetCodeException) root;
            code = nce.getCode();
            extra = nce.getExtra();
        } else {
            code = CmdCodes.SYS_ERROR;
            log.warn("raft processor error", ex);
        }
        EmptyBodyRespPacket errorResp = new EmptyBodyRespPacket(code, root);
        errorResp.extra = extra;
        reqInfo.reqContext.writeRespInBizThreads(errorResp);
    }

    protected EmptyBodyRespPacket createStoppedResp(int groupId) {
        return createGroupStopResp("raft group is stopped: " + groupId, true);
    }

    protected static EmptyBodyRespPacket createGroupStopResp(String msg, boolean retryable) {
        EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.RAFT_GROUP_STOPPED, msg);
        p.extra = groupStopExtra(retryable);
        return p;
    }

    protected static EmptyBodyRespPacket createNotLeaderResp(int leaderId, boolean retryable, String msg) {
        EmptyBodyRespPacket p = new EmptyBodyRespPacket(CmdCodes.NOT_RAFT_LEADER, msg);
        p.extra = notLeaderExtra(leaderId, retryable);
        return p;
    }

    // key=value pairs separated by ';', new fields can be appended.
    private static byte[] notLeaderExtra(int leaderId, boolean retryable) {
        log.warn("not leader, current leader is {}, retryable={}", leaderId, retryable);
        return (RaftExtra.LEADER_ID + "=" + Math.max(0, leaderId) + ";"
                + RaftExtra.RETRYABLE + "=" + retryable).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] groupStopExtra(boolean retryable) {
        return (RaftExtra.RETRYABLE + "=" + retryable).getBytes(StandardCharsets.UTF_8);
    }
}
