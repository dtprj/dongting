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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.ParseUtil;
import com.github.dtprj.dongting.codec.PbCallback;
import com.github.dtprj.dongting.codec.PbException;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.JdkOps.Crc32cChecker;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqPullResp;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;

/**
 * Decodes a pull response, splitting the raw raft log record stream into one {@link DtMsg} per record.
 *
 * @author huangli
 */
public class MqPullRespCallback extends MqPullResp implements PbCallback<MqPullResp> {
    // the fixed header is [totalLen][bizHeaderLen][bodyLen][type/bizType/timestamp][term][prevLogTerm][index][bizKey]
    // future fields are appended after bizKey, before the fixed header crc
    private static final int REC_HEAD_LEN = 12;
    private static final int OFFSET_TIMESTAMP = 12;
    private static final int OFFSET_BIZ_KEY = 36;
    private static final int MIN_FIXED_HEADER_LEN = OFFSET_BIZ_KEY + 8;
    private static final int CRC_LEN = 4;

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final int STATE_HEAD = 0;
    private static final int STATE_FIXED = 1;
    private static final int STATE_FIXED_CRC = 2;
    private static final int STATE_HEADER = 3;
    private static final int STATE_HEADER_CRC = 4;
    private static final int STATE_BODY = 5;
    private static final int STATE_BODY_CRC = 6;

    private Crc32cChecker crc;
    private boolean emptyBody;
    private int recordState = STATE_HEAD;
    private byte[] fixedBuf;
    private int partPos;
    private int fixedHeaderLen;
    private int bizHeaderLen;
    private int bodyLen;
    private long timestamp;
    private byte[] header;
    private byte[] body;
    private int crcPos;
    private int partialCrc;
    // total length of the records field, used to bound the record lengths declared in its content
    private int recordsFieldLen;

    @Override
    public void begin(int len) {
        emptyBody = len == 0;
    }

    @Override
    public void readFix64(DecodeContext context, int index, long value) {
        switch (index) {
            case IDX_QUEUE_ID:
                checkBeforeRecords();
                queueId = value;
                break;
            case IDX_FROM_SEQ:
                checkBeforeRecords();
                fromSeq = value;
                break;
            case IDX_MAX_SEQ:
                checkBeforeRecords();
                maxSeq = value;
                break;
        }
    }

    @Override
    public void readVarNumber(DecodeContext context, int index, long value) {
        switch (index) {
            case IDX_COUNT:
                checkBeforeRecords();
                if (value < 0 || value > ParseUtil.MAX_COLLECTION_SIZE) {
                    throw new PbException("invalid count: " + value);
                }
                count = (int) value;
                break;
            case IDX_TRUNCATED:
                checkBeforeRecords();
                truncated = value != 0;
                break;
            case IDX_READY_FOR_LOCAL_READ:
                checkBeforeRecords();
                readyForLocalRead = value == 1;
                break;
        }
    }

    private void checkBeforeRecords() {
        if (records != null) {
            throw new PbException("metadata must be encoded before records");
        }
    }

    private void checkMetadata() {
        if (queueId <= 0) {
            throw new PbException("invalid queueId: " + queueId);
        }
        if (fromSeq < 0 || count > Long.MAX_VALUE - fromSeq) {
            throw new PbException("invalid fromSeq: " + fromSeq);
        }
        if (truncated && count != 0) {
            throw new PbException("truncated response must not contain records");
        }
    }

    @Override
    public void readBytes(DecodeContext context, int index, ByteBuffer buf, int fieldLen, int currentPos) {
        if (index == IDX_RECORDS) {
            if (currentPos == 0) {
                if (records != null) {
                    throw new PbException("duplicate records field");
                }
                checkMetadata();
                records = fieldLen == 0 ? Collections.emptyList() : ParseUtil.createArrayList(count);
                recordsFieldLen = fieldLen;
            }
            parseRecords(buf);
        }
    }

    @Override
    public MqPullResp getResult(DecodeContext context) {
        if (emptyBody) {
            // error responses carry no body; the net layer checks respCode
            records = Collections.emptyList();
            crc = null;
            return this;
        }
        checkMetadata();
        if (recordState != STATE_HEAD || partPos != 0) {
            throw new PbException("truncated record");
        }
        if (records == null) {
            records = Collections.emptyList();
        }
        ParseUtil.checkCountMatch(count, records.size(), "records");
        crc = null;
        return this;
    }

    private void parseRecords(ByteBuffer src) {
        if (src.hasRemaining() && crc == null) {
            crc = DtUtil.JDK_OPS.newCrc32cChecker();
        }
        while (src.hasRemaining()) {
            switch (recordState) {
                case STATE_HEAD:
                    readRecordHead(src);
                    break;
                case STATE_FIXED:
                    readPart(src, fixedBuf, fixedHeaderLen, STATE_FIXED_CRC);
                    break;
                case STATE_HEADER:
                    readPart(src, header, bizHeaderLen, STATE_HEADER_CRC);
                    break;
                case STATE_BODY:
                    readPart(src, body, bodyLen, STATE_BODY_CRC);
                    break;
                case STATE_FIXED_CRC:
                case STATE_HEADER_CRC:
                case STATE_BODY_CRC:
                    readCrc(src);
                    break;
                default:
                    throw new PbException("invalid record state: " + recordState);
            }
        }
    }

    private void readRecordHead(ByteBuffer src) {
        int start = src.position();
        if (partPos == 0 && src.remaining() >= REC_HEAD_LEN) {
            // fast path: the 12-byte record head is in this chunk, parse it in place
            beginRecord(src.getInt(start), src.getInt(start + 4), src.getInt(start + 8));
            int need = fixedHeaderLen + CRC_LEN;
            if (src.remaining() >= need) {
                crc.reset();
                crc.update(src, fixedHeaderLen);
                if (!crc.check(src.getInt(start + fixedHeaderLen))) {
                    throw crcMismatch();
                }
                initPayload(src.getLong(start + OFFSET_TIMESTAMP), src.getLong(start + OFFSET_BIZ_KEY));
                src.position(start + need);
                return;
            }
            // Leave the cursor at the start so readPart copies the whole header.
            if (fixedBuf == null || fixedBuf.length < fixedHeaderLen) {
                fixedBuf = new byte[fixedHeaderLen];
            }
        } else {
            if (fixedBuf == null) {
                fixedBuf = new byte[MIN_FIXED_HEADER_LEN];
            }
            int n = Math.min(REC_HEAD_LEN - partPos, src.remaining());
            src.get(fixedBuf, partPos, n);
            partPos += n;
            if (partPos < REC_HEAD_LEN) {
                return;
            }
            beginRecord(DtUtil.JDK_OPS.getInt(fixedBuf, 0), DtUtil.JDK_OPS.getInt(fixedBuf, 4),
                    DtUtil.JDK_OPS.getInt(fixedBuf, 8));
            if (fixedBuf.length < fixedHeaderLen) {
                fixedBuf = Arrays.copyOf(fixedBuf, fixedHeaderLen);
            }
        }
        recordState = STATE_FIXED;
    }

    private void beginRecord(int totalLen, int bizHeaderLen, int bodyLen) {
        if (records.size() >= count) {
            throw new PbException("record count exceeds declared count: " + count);
        }
        if (totalLen <= 0 || totalLen > recordsFieldLen || bizHeaderLen < 0 || bodyLen <= 0) {
            throw new PbException("bad record header: totalLen=" + totalLen + ", recordsFieldLen="
                    + recordsFieldLen + ", bizHeaderLen=" + bizHeaderLen + ", bodyLen=" + bodyLen);
        }
        long fixedLen = (long) totalLen - 4
                - (bizHeaderLen == 0 ? 0 : (long) bizHeaderLen + 4)
                - bodyLen - 4;
        if (fixedLen < MIN_FIXED_HEADER_LEN) {
            throw new PbException("bad fixed header len: " + fixedLen);
        }
        this.bizHeaderLen = bizHeaderLen;
        this.bodyLen = bodyLen;
        fixedHeaderLen = (int) fixedLen;
    }

    private void readPart(ByteBuffer src, byte[] dest, int len, int crcState) {
        int crcStart = partPos;
        int n = Math.min(Math.min(len - partPos, src.remaining()), DtUtil.CRC_CHUNK_SIZE);
        src.get(dest, partPos, n);
        partPos += n;
        if (recordState == STATE_FIXED) {
            // Check the whole log header once, including any bytes read by readRecordHead.
            if (partPos < len) {
                return;
            }
            crcStart = 0;
        }
        if (crcStart == 0) {
            crc.reset();
        }
        crc.update(dest, crcStart, partPos - crcStart);
        if (partPos == len) {
            partPos = 0;
            recordState = crcState;
        }
    }

    private void initPayload(long packedTimestamp, long recordQueueId) {
        if (recordQueueId != queueId) {
            throw new PbException("record queueId mismatch: " + recordQueueId + ", " + queueId);
        }
        timestamp = packedTimestamp & 0xFFFF_FFFF_FFFFL;
        header = bizHeaderLen == 0 ? EMPTY_BYTES : new byte[bizHeaderLen];
        body = new byte[bodyLen];
        recordState = bizHeaderLen > 0 ? STATE_HEADER : STATE_BODY;
    }

    private PbException crcMismatch() {
        String part = recordState == STATE_BODY_CRC ? "body"
                : recordState == STATE_HEADER_CRC ? "business header" : "log header";
        return new PbException(part + " CRC32C mismatch: queueId=" + queueId + ", seq=" + (fromSeq + records.size()));
    }

    private void readCrc(ByteBuffer src) {
        int expected;
        if (crcPos == 0 && src.remaining() >= CRC_LEN) {
            expected = src.getInt();
        } else {
            while (crcPos < CRC_LEN && src.hasRemaining()) {
                partialCrc = (partialCrc << 8) | (src.get() & 0xFF);
                crcPos++;
            }
            if (crcPos < CRC_LEN) {
                return;
            }
            expected = partialCrc;
            crcPos = 0;
            partialCrc = 0;
        }
        if (!crc.check(expected)) {
            throw crcMismatch();
        }
        if (recordState == STATE_FIXED_CRC) {
            initPayload(DtUtil.JDK_OPS.getLong(fixedBuf, OFFSET_TIMESTAMP),
                    DtUtil.JDK_OPS.getLong(fixedBuf, OFFSET_BIZ_KEY));
        } else if (recordState == STATE_HEADER_CRC) {
            recordState = STATE_BODY;
        } else {
            finishRecord();
        }
    }

    private void finishRecord() {
        records.add(new DtMsg(queueId, header, body, timestamp, fromSeq + records.size()));

        recordState = STATE_HEAD;
        fixedHeaderLen = 0;
        bizHeaderLen = 0;
        bodyLen = 0;
        header = null;
        body = null;
    }
}
