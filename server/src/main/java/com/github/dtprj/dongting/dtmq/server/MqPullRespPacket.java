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

import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.PbUtil;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.raft.rpc.PreEncodedWritePacket;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * Pre-encoded server side {@link MqPullResp}. Owns the response buffer and pinned TailCache
 * buffers until clean().
 *
 * @author huangli
 */
public final class MqPullRespPacket extends PreEncodedWritePacket {
    private final RefBuffer buffer;
    private final RefBuffer[] cached;
    private final List<ByteBuffer> segments;
    private int nextSegment;

    MqPullRespPacket(RefBuffer buffer, RefBuffer[] cached, List<ByteBuffer> segments, int bodySize) {
        this.buffer = buffer;
        this.cached = cached;
        this.segments = segments;
        this.totalPreEncodedSize = bodySize;
    }

    static int headerSize(long queueId, long fromSeq, int count, boolean truncated,
                          long maxSeq, boolean readyForLocalRead, int bytes) {
        return PbUtil.sizeOfFix64Field(MqPullResp.IDX_QUEUE_ID, queueId)
                + PbUtil.sizeOfFix64Field(MqPullResp.IDX_FROM_SEQ, fromSeq)
                + PbUtil.sizeOfInt32Field(MqPullResp.IDX_COUNT, count)
                + PbUtil.sizeOfInt32Field(MqPullResp.IDX_TRUNCATED, truncated ? 1 : 0)
                + PbUtil.sizeOfFix64Field(MqPullResp.IDX_MAX_SEQ, maxSeq)
                + PbUtil.sizeOfInt32Field(MqPullResp.IDX_READY_FOR_LOCAL_READ, readyForLocalRead ? 1 : 0)
                + (bytes == 0 ? 0 : PbUtil.sizeOfLenFieldPrefix(MqPullResp.IDX_RECORDS, bytes));
    }

    static void writeHeader(ByteBuffer dest, long queueId, long fromSeq, int count, boolean truncated,
                            long maxSeq, boolean readyForLocalRead, int bytes) {
        PbUtil.writeFix64Field(dest, MqPullResp.IDX_QUEUE_ID, queueId);
        PbUtil.writeFix64Field(dest, MqPullResp.IDX_FROM_SEQ, fromSeq);
        PbUtil.writeInt32Field(dest, MqPullResp.IDX_COUNT, count);
        PbUtil.writeInt32Field(dest, MqPullResp.IDX_TRUNCATED, truncated ? 1 : 0);
        PbUtil.writeFix64Field(dest, MqPullResp.IDX_MAX_SEQ, maxSeq);
        PbUtil.writeInt32Field(dest, MqPullResp.IDX_READY_FOR_LOCAL_READ, readyForLocalRead ? 1 : 0);
        if (bytes > 0) {
            PbUtil.writeLenFieldPrefix(dest, MqPullResp.IDX_RECORDS, bytes);
        }
    }

    @Override
    protected int calcActualBodySize() {
        return totalPreEncodedSize;
    }

    @Override
    protected boolean encodeBody(EncodeContext context, ByteBuffer dest) {
        if (segments == null) {
            if (nextSegment != 0) {
                return true;
            }
            nextSegment = 1;
            preEncodedBuffer = buffer.getBuffer();
        } else {
            if (nextSegment == segments.size()) {
                return true;
            }
            preEncodedBuffer = segments.get(nextSegment++);
        }
        return false;
    }

    @Override
    protected void doClean() {
        buffer.release();
        if (cached != null) {
            for (RefBuffer ref : cached) {
                if (ref != null) {
                    ref.release();
                }
            }
        }
    }
}
