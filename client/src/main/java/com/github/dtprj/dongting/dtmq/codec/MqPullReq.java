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
package com.github.dtprj.dongting.dtmq.codec;

import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.PbUtil;

import java.nio.ByteBuffer;

/**
 * @author huangli
 */
public class MqPullReq implements Encodable {
    public static final int IDX_GROUP_ID = 1;
    public static final int IDX_QUEUE_ID = 2;
    public static final int IDX_FROM_SEQ = 3;
    public static final int IDX_LIMIT = 4;
    public static final int IDX_BYTES_LIMIT = 5;
    public static final int IDX_WAIT_MILLIS = 6;
    public static final int IDX_LEADER_ONLY = 7;

    public int groupId;
    // 1-based; 0 is reserved
    public long queueId;
    // 0 starts at the earliest readable record
    public long fromSeq;
    public int limit;
    // raw log byte hint (no metadata); any single record may cross it, collection stops once reached
    public int bytesLimit;
    // 0 disables long polling
    public long waitMillis;
    // true: linearizable, served by leader with lease check (follower answers NOT_RAFT_LEADER);
    // false: read local applied state, may be stale
    public boolean leaderOnly;

    private int encodeSize;

    public MqPullReq() {
    }

    public MqPullReq(int groupId, long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis) {
        this.groupId = groupId;
        this.queueId = queueId;
        this.fromSeq = fromSeq;
        this.limit = limit;
        this.bytesLimit = bytesLimit;
        this.waitMillis = waitMillis;
    }

    @Override
    public int actualSize() {
        if (encodeSize == 0) {
            encodeSize = PbUtil.sizeOfInt32Field(IDX_GROUP_ID, groupId)
                    + PbUtil.sizeOfFix64Field(IDX_QUEUE_ID, queueId)
                    + PbUtil.sizeOfFix64Field(IDX_FROM_SEQ, fromSeq)
                    + PbUtil.sizeOfInt32Field(IDX_LIMIT, limit)
                    + PbUtil.sizeOfInt32Field(IDX_BYTES_LIMIT, bytesLimit)
                    + PbUtil.sizeOfInt64Field(IDX_WAIT_MILLIS, waitMillis)
                    + PbUtil.sizeOfInt32Field(IDX_LEADER_ONLY, leaderOnly ? 1 : 0);
        }
        return encodeSize;
    }

    @Override
    public boolean encode(EncodeContext context, ByteBuffer destBuffer) {
        if (destBuffer.remaining() < actualSize()) {
            return false;
        }
        PbUtil.writeInt32Field(destBuffer, IDX_GROUP_ID, groupId);
        PbUtil.writeFix64Field(destBuffer, IDX_QUEUE_ID, queueId);
        PbUtil.writeFix64Field(destBuffer, IDX_FROM_SEQ, fromSeq);
        PbUtil.writeInt32Field(destBuffer, IDX_LIMIT, limit);
        PbUtil.writeInt32Field(destBuffer, IDX_BYTES_LIMIT, bytesLimit);
        PbUtil.writeInt64Field(destBuffer, IDX_WAIT_MILLIS, waitMillis);
        PbUtil.writeInt32Field(destBuffer, IDX_LEADER_ONLY, leaderOnly ? 1 : 0);
        context.stage = EncodeContext.STAGE_END;
        return true;
    }
}
