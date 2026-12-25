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
package com.github.dtprj.dongting.net;

import com.github.dtprj.dongting.codec.CodecException;
import com.github.dtprj.dongting.codec.Encodable;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.codec.PbUtil;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * @author huangli
 */
public abstract class WritePacket extends Packet implements Encodable {

    static final int STATUS_INIT = 0;
    private static final int STATUS_HEADER_ENCODE_FINISHED = 1;
    private static final int STATUS_ENCODE_FINISHED = 2;

    private int dumpSize;
    private int bodySize;

    private byte[] msgBytes;

    /** Bypass maxOutRequests and maxOutBytes for internal control RPCs. */
    public boolean skipPermit;
    /** Fail rather than wait if a required permit is unavailable. */
    public boolean acquirePermitNoWait;
    int permitBytes; // Original charge across retries, zero if no permit is held.
    int maxPacketSize;

    static final byte UNUSED = 0;
    static final byte SUBMITTED = 1;
    static final byte ENQUEUED = 2;
    byte sendState;

    private static final int MAX_HEADER_SIZE = 4 // length
            + 1 + 1 // uint32 packet_type = 1;
            + 1 + 5 // uint32 command = 2;
            + 1 + 4 // fixed32 seq = 3;
            + 1 + 5 // uint32 resp_code = 4;
            + 1 + 5 // uint32 biz_code = 5;
            // string resp_msg = 6;
            + 1 + 8; // fixed64 timeout_nanos = 7;
            // string extra = 8;


    protected abstract int calcActualBodySize();

    protected abstract boolean encodeBody(EncodeContext context, ByteBuffer dest);

    /** Called once per send attempt before encoding. Return false if the request has expired. */
    protected boolean prepareForSend() {
        return true;
    }

    /** A change in prepareForSend may shrink the body but must not exceed the original size estimate. */
    protected final void resetBodySize() {
        bodySize = 0;
        dumpSize = 0;
    }

    public final int calcMaxPacketSize() {
        if (maxPacketSize == 0) {
            byte[] msgBytes = getMsgBytes();
            maxPacketSize = MAX_HEADER_SIZE
                    + (msgBytes == null ? 0 : msgBytes.length)
                    + (extra == null ? 0 : extra.length)
                    + actualBodySize();
        }
        return maxPacketSize;
    }

    public final int actualBodySize() {
        int bodySize = this.bodySize;
        if (bodySize == 0) {
            bodySize = calcActualBodySize();
            this.bodySize = bodySize;
        }
        return bodySize;
    }

    private byte[] getMsgBytes() {
        if (msgBytes == null && msg != null) {
            msgBytes = msg.getBytes(StandardCharsets.UTF_8);
        }
        return msgBytes;
    }

    @Override
    public final int actualSize() {
        int dumpSize = this.dumpSize;
        if (dumpSize == 0) {
            dumpSize = 4 // length
                    + PbUtil.sizeOfInt32Field(IDX_TYPE, packetType) // uint32 packet_type = 1;
                    + PbUtil.sizeOfInt32Field(IDX_COMMAND, command) // uint32 command = 2;
                    + PbUtil.sizeOfFix32Field(IDX_SEQ, seq) // fixed32 seq = 3;
                    + PbUtil.sizeOfInt32Field(IDX_RESP_CODE, respCode) // uint32 resp_code = 4;
                    + PbUtil.sizeOfInt32Field(IDX_BIZ_CODE, bizCode) // uint32 biz_code = 5;
                    + PbUtil.sizeOfBytesField(IDX_MSG, getMsgBytes()) // string resp_msg = 6;
                    + PbUtil.sizeOfFix64Field(IDX_TIMEOUT, timeout) // fixed64 timeout = 7;
                    + PbUtil.sizeOfBytesField(IDX_EXTRA, extra); // bytes extra = 8;
            int bodySize = actualBodySize();
            if (bodySize > 0) {
                // bytes body = 15;
                dumpSize += PbUtil.sizeOfLenField(IDX_BODY, bodySize);
            }
            this.dumpSize = dumpSize;
        }
        return dumpSize;
    }

    @Override
    public final boolean encode(EncodeContext context, ByteBuffer buf) {
        int step = context.stage;
        if (step == STATUS_INIT) {
            if (buf.remaining() < actualSize() - actualBodySize()) {
                return false;
            } else {
                writeHeader(buf);
                if (bodySize > 0) {
                    context.createOrGetNestedContext().reset();
                }
                step = STATUS_HEADER_ENCODE_FINISHED;
            }
        }
        boolean finish = false;
        if (step == STATUS_HEADER_ENCODE_FINISHED) {
            try {
                if (bodySize > 0) {
                    int x = buf.position();
                    finish = encodeBody(context.createOrGetNestedContext(), buf);
                    x = buf.position() - x;
                    if (finish) {
                        if (bodySize != x + context.pending) {
                            throw new CodecException(this + " body size not match actual encoded size: "
                                    + bodySize + ", " + (x + context.pending));
                        }
                    } else {
                        context.pending += x;
                    }
                } else {
                    finish = true;
                }
            } finally {
                if (finish) {
                    step = STATUS_ENCODE_FINISHED;
                }
            }
        } else {
            throw new NetException("invalid status: " + step);
        }
        context.stage = step;
        return finish;
    }

    public final void writeHeader(ByteBuffer buf) {
        buf.putInt(actualSize() - 4); //not include self
        PbUtil.writeInt32Field(buf, IDX_TYPE, packetType);
        PbUtil.writeInt32Field(buf, IDX_COMMAND, command);
        PbUtil.writeFix32Field(buf, IDX_SEQ, seq);
        PbUtil.writeInt32Field(buf, IDX_RESP_CODE, respCode);
        PbUtil.writeInt32Field(buf, IDX_BIZ_CODE, bizCode);
        PbUtil.writeBytesField(buf, IDX_MSG, getMsgBytes());
        PbUtil.writeFix64Field(buf, IDX_TIMEOUT, timeout);
        PbUtil.writeBytesField(buf, IDX_EXTRA, extra);
        if (bodySize > 0) {
            PbUtil.writeLenFieldPrefix(buf, Packet.IDX_BODY, bodySize);
        }
    }

    /**
     * may be called in io thread (or other thread).
     */
    protected void doClean() {
    }

    public void prepareRetry() {
        sendState = UNUSED;
        cleaned = false;
    }

    public boolean canRetry() {
        return false;
    }

    /**
     * Returns true when the next item to encode is a pre-encoded buffer.
     * This method is query-only relative to the iterator position of {@link #getPreEncodedBuffer()}:
     * it checks whether a subsequent call to {@code getPreEncodedBuffer()} would return a non-null buffer,
     * without advancing the iterator.
     *
     * @return true if the next call to {@link #getPreEncodedBuffer()} would return a non-null buffer
     */
    public boolean hasPreEncodedBuffer() {
        return false;
    }

    /**
     * Returns the total size of all pre-encoded buffers for writeBuffer estimation.
     * Subclasses with pre-encoded buffers should override this.
     * The framework uses calcMaxPacketSize() - getTotalPreEncodedBufferSize() to estimate
     * the writeBuffer size needed for header and inline body data.
     *
     * <p>The subclass should ensure each call of this method return same value.
     *
     * @return the total size of all pre-encoded buffers
     */
    public int getTotalPreEncodedBufferSize() {
        return 0;
    }

    /**
     * Returns the pre-encoded body buffer for zero-copy write.
     * This method has iterator semantics: each call returns the next buffer,
     * and the WritePacket subclass maintains an internal index.
     * The framework ensures this buffer is not used after {@link #doClean()} is called.
     *
     * @return the pre-encoded body buffer, or null if not pre-encoded
     */
    public ByteBuffer getPreEncodedBuffer() {
        return null;
    }

}
