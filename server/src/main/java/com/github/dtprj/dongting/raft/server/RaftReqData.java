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

import com.github.dtprj.dongting.buf.Buffers;
import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.common.DtBugException;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.store.LogHeader;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * @author huangli
 */
public class RaftReqData {

    // item is [itemStart, itemStart + totalLen); prepareReadBiz*() move the cursor, call reset() after use
    public final RefBuffer buffer;
    public final int totalLen;
    private final int itemStart;

    public int bizHeaderLen;
    public int bodyLen;
    public int type;
    public int bizType;
    public int term;
    public int prevLogTerm;
    public long index;
    public long bizKey;
    public long timestamp;

    /** the cursor must already delimit the item [position, limit); call prepareForEncode() after positioning */
    public RaftReqData(RefBuffer fullBuffer) {
        this.buffer = fullBuffer;
        this.totalLen = fullBuffer.actualSize();
        this.itemStart = fullBuffer.getBuffer().position();
        checkRange();
    }

    /**
     * @param header     the log header to copy fields from
     * @param fullBuffer the full buffer containing the raw log item; {@code null} to create a
     *                   dummy instance without buffer, used when the log item is decoded on
     *                   the fly (e.g. apply path) and the raw bytes are not needed.
     */
    public RaftReqData(LogHeader header, RefBuffer fullBuffer) {
        this.buffer = fullBuffer;
        this.totalLen = fullBuffer == null ? header.totalLen : fullBuffer.actualSize();
        this.itemStart = fullBuffer == null ? 0 : fullBuffer.getBuffer().position();
        if (fullBuffer != null) {
            checkRange();
        }
        this.bizHeaderLen = header.bizHeaderLen;
        this.bodyLen = header.bodyLen;
        this.type = header.type;
        this.bizType = header.bizType;
        this.term = header.term;
        this.prevLogTerm = header.prevLogTerm;
        this.index = header.index;
        this.bizKey = header.bizKey;
        this.timestamp = header.timestamp;
    }

    public ByteBuffer prepareReadBizHeader() {
        if (bizHeaderLen == 0) {
            return null;
        }
        return range(LogHeader.ITEM_HEADER_SIZE, LogHeader.ITEM_HEADER_SIZE + bizHeaderLen);
    }

    public ByteBuffer prepareReadBizBody() {
        if (bodyLen == 0) {
            return null;
        }
        int start = LogHeader.ITEM_HEADER_SIZE
                + (bizHeaderLen > 0 ? bizHeaderLen + 4 : 0);
        return range(start, start + bodyLen);
    }

    public void reset() {
        range(0, totalLen);
    }

    /** the cursor must delimit the item, call it before slicing or reading the whole item */
    public ByteBuffer itemBuffer() {
        ByteBuffer buf = buffer.getBuffer();
        int remaining = buf.remaining();
        if (remaining != totalLen) {
            BugLog.logAndThrow("item must be [position, limit): remaining="
                    + remaining + ", totalLen=" + totalLen + ", index=" + index);
        }
        return buf;
    }

    // [start, end) relative to the item start
    private ByteBuffer range(int start, int end) {
        ByteBuffer buf = buffer.getBuffer();
        return buf.limit(itemStart + end).position(itemStart + start);
    }

    private void checkRange() {
        if (totalLen < LogHeader.ITEM_HEADER_SIZE) {
            throw new IllegalArgumentException("item must contain the log header: totalLen=" + totalLen);
        }
        int remaining = buffer.getBuffer().remaining();
        if (remaining != totalLen) {
            throw new IllegalArgumentException("item must be [position, limit): remaining="
                    + remaining + ", totalLen=" + totalLen);
        }
    }

    private static void checkBizType(int bizType) {
        if (bizType < 0 || bizType > 255) {
            // we use 1 byte to store bizType in raft log
            throw new IllegalArgumentException("bizType must be in [0, 255]");
        }
    }

    public static RaftReqData build(int type, int bizType) {
        checkBizType(bizType);
        ByteBuffer buf = ByteBuffer.allocate(LogHeader.ITEM_HEADER_SIZE);
        RefBuffer refBuffer = RefBuffer.wrap(buf);
        refBuffer.prepareForEncode();
        RaftReqData data = new RaftReqData(refBuffer);
        data.type = type;
        data.bizType = bizType;
        return data;
    }

    public static RaftReqData build(int type, int bizType, Encodable bizBody) {
        return build(null, type, bizType, bizBody);
    }

    public static RaftReqData build(Buffers buffers, int type, int bizType, Encodable bizBody) {
        checkBizType(bizType);
        if (bizBody == null) {
            return build(type, bizType);
        }
        int bodyLen = bizBody.actualSize();
        if (bodyLen == 0) {
            return build(type, bizType);
        }

        int totalLen = LogHeader.computeTotalLen(0, bodyLen);

        ByteBuffer buf;
        RefBuffer refBuffer;
        boolean releaseIfError = false;
        if (buffers == null) {
            buf = ByteBuffer.allocate(totalLen);
            refBuffer = RefBuffer.wrap(buf);
        } else {
            refBuffer = totalLen >= RaftServerConfig.GATHERING_WRITE_THRESHOLD ? buffers.borrowDirect(totalLen) : buffers.borrow(totalLen);
            releaseIfError = true;
            buf = refBuffer.getBuffer();
        }
        try {
            int bodyStart = LogHeader.ITEM_HEADER_SIZE;
            int bodyEnd = bodyStart + bodyLen;
            buf.position(bodyStart);
            EncodeContext c = new EncodeContext(null);
            CRC32C crc = new CRC32C();
            int chunkStart = bodyStart;
            while (true) {
                int chunkEnd = chunkStart + DtUtil.CRC_CHUNK_SIZE;
                buf.limit(Math.min(chunkEnd, bodyEnd));
                boolean finished = bizBody.encode(c, buf);
                int pos = buf.position();
                RaftUtil.updateCrc(crc, buf, chunkStart, pos - chunkStart);
                if (finished) {
                    if (pos != bodyEnd) {
                        throw new DtBugException("encode finished at wrong position: " + pos);
                    }
                    break;
                } else {
                    if (pos >= bodyEnd) {
                        throw new DtBugException("encode not finished at expected position: " + bodyEnd);
                    }
                    if (chunkEnd >= bodyEnd) {
                        throw new DtBugException("encode not finished when dest buffer has enough space");
                    }
                }
                chunkStart = pos;
            }
            buf.limit(totalLen);
            buf.putInt((int) crc.getValue());
            buf.flip();
            refBuffer.prepareForEncode();
            RaftReqData data = new RaftReqData(refBuffer);
            data.type = type;
            data.bizType = bizType;
            data.bodyLen = bodyLen;
            return data;
        } catch (RuntimeException | Error e) {
            if(releaseIfError){
                refBuffer.release();
            }
            throw e;
        }
    }

    public void retain() {
        if (buffer != null) {
            buffer.retain();
        }
    }

    public void release() {
        if (buffer != null) {
            buffer.release();
        }
    }
}
