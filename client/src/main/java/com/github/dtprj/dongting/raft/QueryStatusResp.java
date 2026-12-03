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

import com.github.dtprj.dongting.codec.CodecException;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.ParseUtil;
import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.EncodeUtil;
import com.github.dtprj.dongting.codec.PbCallback;
import com.github.dtprj.dongting.codec.PbUtil;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashSet;

/**
 * @author huangli
 */
public class QueryStatusResp extends RaftConfigRpcData implements Encodable {
//    int32 group_id = 1;
//    int32 node_id = 2;
//    int32 flag = 3;
//    int32 term = 4;
//    int32 leader_id = 5;
//    fixed64 commit_index = 6;
//    fixed64 last_applied = 7;
//    fixed64 last_apply_time_to_now_millis = 8;
//    fixed64 last_log_index = 9;
//    fixed64 apply_lag_millis = 10;
//    repeated fixed32 members = 11[packed = false];
//    repeated fixed32 observers = 12[packed = false];
//    repeated fixed32 prepared_members = 13[packed = false];
//    repeated fixed32 prepared_observers = 14[packed = false];
//    fixed64 last_config_change_index = 15;
//    fixed64 persisted_commit_index = 16;
//    int32 role = 17;
//    string first_error = 100;

    private static final int IDX_GROUP_ID = 1;
    private static final int IDX_NODE_ID = 2;
    private static final int IDX_FLAG = 3;
    private static final int IDX_TERM = 4;
    private static final int IDX_LEADER_ID = 5;
    private static final int IDX_COMMIT_INDEX = 6;
    private static final int IDX_LAST_APPLIED = 7;
    private static final int IDX_LAST_APPLY_TIME_TO_NOW_MILLIS = 8;
    private static final int IDX_LAST_LOG_INDEX = 9;
    private static final int IDX_APPLY_LAG_MILLIS = 10;
    private static final int IDX_MEMBERS = 11;
    private static final int IDX_OBSERVERS = 12;
    private static final int IDX_PREPARED_MEMBERS = 13;
    private static final int IDX_PREPARED_OBSERVERS = 14;
    private static final int IDX_LAST_CONFIG_CHANGE_INDEX = 15;
    private static final int IDX_PERSISTED_COMMIT_INDEX = 16;
    private static final int IDX_ROLE = 17;
    private static final int IDX_FIRST_ERROR = 100;

    public int nodeId;
    private int flag;
    public int leaderId;
    public long commitIndex;
    public long lastApplied;
    public long lastApplyTimeToNowMillis;
    public long lastLogIndex;
    public long applyLagMillis; // the time delay from commit to apply, sampled update.
    public long lastConfigChangeIndex;
    public String firstError;
    public long persistedCommitIndex;

    // see RaftRole for wire values
    public int role;

    public static final DecoderCallbackCreator<QueryStatusResp> DECODER = ctx -> ctx.toDecoderCallback(
            new Callback());

    private int size;
    private int headerSize;

    private static final int FLAG_MASK_INIT_FINISHED = 1;
    private static final int FLAG_MASK_INIT_FAILED = 1 << 1;
    private static final int FLAG_MASK_GROUP_READY = 1 << 2;
    private static final int FLAG_BUG = 1 << 3;
    private static final int FLAG_MASK_SHOULD_STOP = 1 << 4;
    private static final int FLAG_MASK_FINISHED = 1 << 5;
    private static final int FLAG_MASK_FATAL_ERROR = 1 << 6;
    private static final int FLAG_MASK_INSTALL_SNAPSHOT = 1 << 7;
    private static final int FLAG_MASK_READY_FOR_LOCAL_READ = 1 << 8;

    public QueryStatusResp() {
    }

    public void setInitFinished(boolean v) {
        setFlag(FLAG_MASK_INIT_FINISHED, v);
    }

    public void setInitFailed(boolean v) {
        setFlag(FLAG_MASK_INIT_FAILED, v);
    }

    public void setGroupReady(boolean v) {
        setFlag(FLAG_MASK_GROUP_READY, v);
    }

    public void setBug(boolean v) {
        setFlag(FLAG_BUG, v);
    }

    public void setShouldStop(boolean v) {
        setFlag(FLAG_MASK_SHOULD_STOP, v);
    }

    public void setFinished(boolean v) {
        setFlag(FLAG_MASK_FINISHED, v);
    }

    public void setFatalError(boolean v) {
        setFlag(FLAG_MASK_FATAL_ERROR, v);
    }

    public void setInstallSnapshot(boolean v) {
        setFlag(FLAG_MASK_INSTALL_SNAPSHOT, v);
    }

    public void setReadyForLocalRead(boolean v) {
        setFlag(FLAG_MASK_READY_FOR_LOCAL_READ, v);
    }

    private void setFlag(int mask, boolean v) {
        if (v) {
            flag |= mask;
        } else {
            flag &= ~mask;
        }
    }

    public boolean isInitFinished() {
        return (flag & FLAG_MASK_INIT_FINISHED) != 0;
    }

    public boolean isInitFailed() {
        return (flag & FLAG_MASK_INIT_FAILED) != 0;
    }

    public boolean isGroupReady() {
        return (flag & FLAG_MASK_GROUP_READY) != 0;
    }

    public boolean isBug() {
        return (flag & FLAG_BUG) != 0;
    }

    public boolean isShouldStop() {
        return (flag & FLAG_MASK_SHOULD_STOP) != 0;
    }

    public boolean isFinished() {
        return (flag & FLAG_MASK_FINISHED) != 0;
    }

    public boolean isFatalError() {
        return (flag & FLAG_MASK_FATAL_ERROR) != 0;
    }

    public boolean isInstallSnapshot() {
        return (flag & FLAG_MASK_INSTALL_SNAPSHOT) != 0;
    }

    /** Whether this node can serve reads that tolerate stale data; computed by the server. */
    public boolean isReadyForLocalRead() {
        return (flag & FLAG_MASK_READY_FOR_LOCAL_READ) != 0;
    }

    public boolean isStopped() {
        return isShouldStop() || isFatalError() || isFinished();
    }

    @Override
    public int actualSize() {
        if (size == 0) {
            size = headerSize() + PbUtil.sizeOfUTF8(IDX_FIRST_ERROR, firstError);
        }
        return size;
    }

    private int headerSize() {
        if (headerSize == 0) {
            headerSize = PbUtil.sizeOfInt32Field(IDX_GROUP_ID, groupId)
                    + PbUtil.sizeOfInt32Field(IDX_NODE_ID, nodeId)
                    + PbUtil.sizeOfInt32Field(IDX_FLAG, flag)
                    + PbUtil.sizeOfInt32Field(IDX_TERM, term)
                    + PbUtil.sizeOfInt32Field(IDX_LEADER_ID, leaderId)
                    + PbUtil.sizeOfFix64Field(IDX_COMMIT_INDEX, commitIndex)
                    + PbUtil.sizeOfFix64Field(IDX_LAST_APPLIED, lastApplied)
                    + PbUtil.sizeOfFix64Field(IDX_LAST_APPLY_TIME_TO_NOW_MILLIS, lastApplyTimeToNowMillis)
                    + PbUtil.sizeOfFix64Field(IDX_LAST_LOG_INDEX, lastLogIndex)
                    + PbUtil.sizeOfFix64Field(IDX_APPLY_LAG_MILLIS, applyLagMillis)
                    + PbUtil.sizeOfFix32Field(IDX_MEMBERS, members)
                    + PbUtil.sizeOfFix32Field(IDX_OBSERVERS, observers)
                    + PbUtil.sizeOfFix32Field(IDX_PREPARED_MEMBERS, preparedMembers)
                    + PbUtil.sizeOfFix32Field(IDX_PREPARED_OBSERVERS, preparedObservers)
                    + PbUtil.sizeOfFix64Field(IDX_LAST_CONFIG_CHANGE_INDEX, lastConfigChangeIndex)
                    + PbUtil.sizeOfFix64Field(IDX_PERSISTED_COMMIT_INDEX, persistedCommitIndex)
                    + PbUtil.sizeOfInt32Field(IDX_ROLE, role);
        }
        return headerSize;
    }

    @Override
    public boolean encode(EncodeContext context, ByteBuffer destBuffer) {
        switch (context.stage) {
            case EncodeContext.STAGE_BEGIN: {
                if (destBuffer.remaining() < headerSize()) {
                    return false;
                }
                PbUtil.writeInt32Field(destBuffer, IDX_GROUP_ID, groupId);
                PbUtil.writeInt32Field(destBuffer, IDX_NODE_ID, nodeId);
                PbUtil.writeInt32Field(destBuffer, IDX_FLAG, flag);
                PbUtil.writeInt32Field(destBuffer, IDX_TERM, term);
                PbUtil.writeInt32Field(destBuffer, IDX_LEADER_ID, leaderId);
                PbUtil.writeFix64Field(destBuffer, IDX_COMMIT_INDEX, commitIndex);
                PbUtil.writeFix64Field(destBuffer, IDX_LAST_APPLIED, lastApplied);
                PbUtil.writeFix64Field(destBuffer, IDX_LAST_APPLY_TIME_TO_NOW_MILLIS, lastApplyTimeToNowMillis);
                PbUtil.writeFix64Field(destBuffer, IDX_LAST_LOG_INDEX, lastLogIndex);
                PbUtil.writeFix64Field(destBuffer, IDX_APPLY_LAG_MILLIS, applyLagMillis);
                PbUtil.writeFix32Field(destBuffer, IDX_MEMBERS, members);
                PbUtil.writeFix32Field(destBuffer, IDX_OBSERVERS, observers);
                PbUtil.writeFix32Field(destBuffer, IDX_PREPARED_MEMBERS, preparedMembers);
                PbUtil.writeFix32Field(destBuffer, IDX_PREPARED_OBSERVERS, preparedObservers);
                PbUtil.writeFix64Field(destBuffer, IDX_LAST_CONFIG_CHANGE_INDEX, lastConfigChangeIndex);
                PbUtil.writeFix64Field(destBuffer, IDX_PERSISTED_COMMIT_INDEX, persistedCommitIndex);
                PbUtil.writeInt32Field(destBuffer, IDX_ROLE, role);
                context.stage = IDX_PERSISTED_COMMIT_INDEX;
            }
            // fall through
            case IDX_PERSISTED_COMMIT_INDEX:
                // the first_error field may be very long, so it supports partial write
                return EncodeUtil.encodeUTF8(context, destBuffer, IDX_FIRST_ERROR, firstError);
            default:
                throw new CodecException(context);
        }
    }

    public static final class Callback implements PbCallback<QueryStatusResp> {
        private final QueryStatusResp resp = new QueryStatusResp();

        @Override
        public void readVarNumber(DecodeContext context, int index, long value) {
            switch (index) {
                case IDX_GROUP_ID:
                    resp.groupId = (int) value;
                    break;
                case IDX_NODE_ID:
                    resp.nodeId = (int) value;
                    break;
                case IDX_FLAG:
                    resp.flag = (int) value;
                    break;
                case IDX_TERM:
                    resp.term = (int) value;
                    break;
                case IDX_LEADER_ID:
                    resp.leaderId = (int) value;
                    break;
                case IDX_ROLE:
                    resp.role = (int) value;
                    break;
            }
        }

        @Override
        public void readFix32(DecodeContext context, int index, int value) {
            switch (index) {
                case IDX_MEMBERS:
                    if (resp.members == Collections.EMPTY_SET) {
                        resp.members = new HashSet<>();
                    }
                    resp.members.add(value);
                    break;
                case IDX_OBSERVERS:
                    if (resp.observers == Collections.EMPTY_SET) {
                        resp.observers = new HashSet<>();
                    }
                    resp.observers.add(value);
                    break;
                case IDX_PREPARED_MEMBERS:
                    if (resp.preparedMembers == Collections.EMPTY_SET) {
                        resp.preparedMembers = new HashSet<>();
                    }
                    resp.preparedMembers.add(value);
                    break;
                case IDX_PREPARED_OBSERVERS:
                    if (resp.preparedObservers == Collections.EMPTY_SET) {
                        resp.preparedObservers = new HashSet<>();
                    }
                    resp.preparedObservers.add(value);
                    break;
            }
        }

        @Override
        public void readFix64(DecodeContext context, int index, long value) {
            switch (index) {
                case IDX_COMMIT_INDEX:
                    resp.commitIndex = value;
                    break;
                case IDX_LAST_APPLIED:
                    resp.lastApplied = value;
                    break;
                case IDX_LAST_APPLY_TIME_TO_NOW_MILLIS:
                    resp.lastApplyTimeToNowMillis = value;
                    break;
                case IDX_LAST_LOG_INDEX:
                    resp.lastLogIndex = value;
                    break;
                case IDX_APPLY_LAG_MILLIS:
                    resp.applyLagMillis = value;
                    break;
                case IDX_LAST_CONFIG_CHANGE_INDEX:
                    resp.lastConfigChangeIndex = value;
                    break;
                case IDX_PERSISTED_COMMIT_INDEX:
                    resp.persistedCommitIndex = value;
                    break;
            }
        }

        @Override
        public void readBytes(DecodeContext context, int index, ByteBuffer buf, int fieldLen, int currentPos) {
            if (index == IDX_FIRST_ERROR) {
                resp.firstError = ParseUtil.parseUTF8(context, buf, fieldLen, currentPos);
            }
        }

        @Override
        public QueryStatusResp getResult(DecodeContext context) {
            return resp;
        }
    }
}
