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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.PbIntCallback;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.impl.RaftMember;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.server.RaftServer;

/**
 * @author huangli
 */
public class QueryStatusProcessor extends RaftSequenceProcessor<Integer> {

    private static final long READY_FOR_LOCAL_READ_MAX_NANOS = 15_000_000_000L;

    public QueryStatusProcessor(RaftServer raftServer) {
        // query status enabled on replicate port and service port
        super(raftServer, true, true);
    }

    @Override
    public DecoderCallback<Integer> createDecoderCallback(int command, DecodeContext context) {
        return context.toDecoderCallback(new PbIntCallback());
    }

    @Override
    protected int getGroupId(Integer body) {
        return body;
    }

    @Override
    protected FiberFrame<Void> processInFiberGroup(ReqInfoEx<Integer> reqInfo) {
        RaftStatusImpl raftStatus = reqInfo.raftGroup.groupComponents.raftStatus;
        QueryStatusResp resp = buildQueryStatusResp(raftServer.getServerConfig().nodeId, raftStatus);

        EncodableBodyWritePacket wf = new EncodableBodyWritePacket(resp);
        wf.respCode = CmdCodes.SUCCESS;
        reqInfo.reqContext.writeRespInBizThreads(wf);
        return FiberFrame.voidCompletedFrame();
    }

    public static QueryStatusResp buildQueryStatusResp(int nodeId, RaftStatusImpl raftStatus) {
        QueryStatusResp resp = new QueryStatusResp();
        resp.groupId = raftStatus.groupId;
        resp.nodeId = nodeId;
        resp.setInitFinished(raftStatus.isInitFinished());
        resp.setInitFailed(raftStatus.initFailed);
        resp.setGroupReady(raftStatus.isGroupReady());
        resp.setBug(BugLog.getCount() != 0);
        resp.setShouldStop(raftStatus.isShouldStop());
        resp.setFatalError(raftStatus.isFatalError());
        resp.setInstallSnapshot(raftStatus.installSnapshot);
        resp.setFinished(raftStatus.fiberGroup.isFinished());
        resp.setReadyForLocalRead(isReadyForLocalRead(raftStatus));
        RaftMember leader = raftStatus.getCurrentLeader();
        resp.leaderId = leader == null ? 0 : leader.nodeId;
        resp.term = raftStatus.currentTerm;
        resp.commitIndex = raftStatus.commitIndex;
        resp.lastApplied = raftStatus.getLastApplied();
        resp.lastApplyTimeToNowMillis = (raftStatus.ts.nanoTime - raftStatus.lastApplyNanos) / 1_000_000L;
        resp.lastLogIndex = raftStatus.lastLogIndex;
        resp.applyLagMillis = raftStatus.applyLagNanos / 1_000_000L;
        resp.members = raftStatus.nodeIdOfMembers;
        resp.observers = raftStatus.nodeIdOfObservers;
        resp.preparedMembers = raftStatus.nodeIdOfPreparedMembers;
        resp.preparedObservers = raftStatus.nodeIdOfPreparedObservers;
        resp.lastConfigChangeIndex = raftStatus.lastConfigChangeIndex;
        resp.firstError = BugLog.getFirstError();
        resp.persistedCommitIndex = raftStatus.persistedCommitIndex;
        // defensive: role is null only before group init sets it
        RaftRole role = raftStatus.getRole();
        resp.role = role == null ? RaftRole.none.code : role.code;
        return resp;
    }

    private static boolean isReadyForLocalRead(RaftStatusImpl raftStatus) {
        return !raftStatus.isShouldStop() && !raftStatus.isFatalError()
                && raftStatus.isInitFinished() && !raftStatus.initFailed && !raftStatus.installSnapshot
                && raftStatus.getRole() != RaftRole.none
                && raftStatus.ts.nanoTime - raftStatus.lastApplyNanos <= READY_FOR_LOCAL_READ_MAX_NANOS
                && raftStatus.applyLagNanos <= READY_FOR_LOCAL_READ_MAX_NANOS;
    }
}
