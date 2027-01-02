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
import com.github.dtprj.dongting.codec.Decoder;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.ParseUtil;
import com.github.dtprj.dongting.codec.PbException;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.dtmq.codec.MqPullRespCallback;
import com.github.dtprj.dongting.dtmq.proto.DtMq;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.util.CodecTestUtil;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqPullRespTest {
    private static final byte[] HEADER = {7, 0, -1, 3};

    @Test
    void testDecode() {
        long ts1 = 0x123456789ABL;
        long ts2 = 0x23456789ABCL;
        byte[] r1 = record(11, ts1, HEADER, new byte[]{1, 2, 3});
        byte[] r2 = record(11, ts2, new byte[0], new byte[]{4, 5});
        byte[] data = response(11, 100, 2, false, r1, r2);

        assertDecoded(decode(data, data.length));
        assertDecoded(decode(data, 1));
        assertDecoded(decode(data, 3));
        assertDecoded(decode(data, 7));
        // Every two-chunk split, including splits inside CRC fields.
        for (int i = 1; i < data.length; i++) {
            assertDecoded(decodeSplit(data, i));
        }
    }

    @Test
    void testRejectCorruptRecord() {
        byte[] record = record(11, 123, HEADER, new byte[]{1, 2, 3});
        int bodyStart = LogHeader.ITEM_HEADER_SIZE + HEADER.length + Integer.BYTES;
        for (int offset : new int[]{LogHeader.OFFSET_INDEX, LogHeader.ITEM_HEADER_SIZE, bodyStart}) {
            byte[] corrupt = record.clone();
            corrupt[offset] ^= 1;
            assertInvalid(response(11, 100, 2, false, record, corrupt));
        }
    }

    @Test
    void testHeaderEncoding() throws Exception {
        byte[] record = record(11, 123, HEADER, new byte[]{1, 2, 3});
        assertHeaderEncoding(11, 100, 1, false, 105, true, record);
        assertHeaderEncoding(11, 0, 0, false, -1, false, new byte[0]);
        assertHeaderEncoding(Long.MAX_VALUE, Long.MAX_VALUE, 0, true, 0, false, new byte[0]);
    }

    private static void assertHeaderEncoding(long queueId, long fromSeq, int count,
                                             boolean truncated, long maxSeq, boolean ready, byte[] records) throws Exception {
        int headerSize = MqPullRespPacket.headerSize(queueId, fromSeq, count, truncated, maxSeq, ready, records.length);
        ByteBuffer buf = ByteBuffer.allocate(headerSize + records.length);
        MqPullRespPacket.writeHeader(buf, queueId, fromSeq, count, truncated, maxSeq, ready, records.length);
        assertEquals(headerSize, buf.position());
        buf.put(records);
        DtMq.MqPullResp pb = DtMq.MqPullResp.parseFrom(buf.array());
        assertEquals(queueId, pb.getQueueId());
        assertEquals(fromSeq, pb.getFromSeq());
        assertEquals(count, pb.getCount());
        assertEquals(truncated, pb.getTruncated());
        assertEquals(maxSeq, pb.getMaxSeq());
        assertEquals(ready, pb.getReadyForLocalRead());
        assertArrayEquals(records, pb.getRecords().toByteArray());
        assertArrayEquals(pb.toByteArray(), buf.array());
        MqPullResp decoded = decode(buf.array(), 1);
        assertEquals(maxSeq, decoded.maxSeq);
        assertEquals(ready, decoded.readyForLocalRead);
    }

    @Test
    void testRejectEmptyBody() {
        byte[] record = record(11, 1, HEADER, null);
        assertInvalid(response(11, 0, 1, false, record));
    }

    @Test
    void testDecodeEmpty() {
        for (boolean truncated : new boolean[]{false, true}) {
            MqPullResp resp = decode(response(11, 100, 0, truncated), 1);
            assertEquals(11, resp.queueId);
            assertEquals(100, resp.fromSeq);
            assertEquals(0, resp.count);
            assertEquals(truncated, resp.truncated);
            assertTrue(resp.records.isEmpty());
        }
        // error responses carry no body
        MqPullResp err = decode(new byte[0], 1);
        assertEquals(0, err.count);
        assertTrue(err.records.isEmpty());
    }

    @Test
    void testInvalidMetadata() {
        // a non-empty body: proto3 omits default values, so (0, 0, 0, false) encodes as an empty body
        assertInvalid(response(0, 5, 0, false));
        assertInvalid(response(-1, 0, 0, false));
        assertInvalid(response(11, -1, 0, false));
        assertInvalid(response(11, 0, -1, false));
        assertInvalid(response(11, 0, ParseUtil.MAX_COLLECTION_SIZE + 1, false));
        byte[] record = record(11, 1, HEADER, new byte[]{1});
        assertInvalid(response(11, Long.MAX_VALUE, 1, false, record));
        assertInvalid(response(11, 0, 1, true, record));
        assertInvalid(response(11, 0, 0, true, record));
    }

    @Test
    void testRecordCountAndQueueIdMismatch() {
        byte[] record = record(11, 1, HEADER, new byte[]{1});
        assertInvalid(response(11, 0, 0, false, record));
        assertInvalid(response(11, 0, 2, false, record));
        assertInvalid(response(11, 0, 1, false, record, record));
        assertInvalid(response(22, 0, 1, false, record));
    }

    @Test
    void testMetadataAfterRecordsAndDuplicateRecords() {
        byte[] record = record(11, 1, HEADER, new byte[]{1});
        byte[] data = response(11, 0, 1, false, record);
        byte[] metadata = DtMq.MqPullResp.newBuilder().setFromSeq(100).build().toByteArray();
        assertInvalid(concat(data, metadata));
        byte[] records = DtMq.MqPullResp.newBuilder().setRecords(ByteString.copyFrom(record)).build().toByteArray();
        assertInvalid(concat(data, records));
        assertInvalid(concat(records, response(11, 0, 1, false)));
    }

    private static void assertInvalid(byte[] data) {
        assertThrows(PbException.class, () -> decode(data, Math.max(1, data.length)));
        assertThrows(PbException.class, () -> decode(data, 1));
    }

    @Test
    void testDecodeTruncatedRecords() {
        byte[] record = record(11, 123, new byte[]{1, 2, 3}, new byte[]{4, 5});
        for (int len = 0; len < record.length; len++) {
            byte[] data = response(11, 0, 1, false, Arrays.copyOf(record, len));
            assertThrows(PbException.class, () -> decode(data, 7), "truncated at " + len);
        }
        assertInvalid(response(11, 0, 1, false));
    }

    @Test
    void testRecordLenExceedsRecordsField() {
        byte[] record = record(11, 1, HEADER, new byte[]{1, 2, 3});
        ByteBuffer.wrap(record).putInt(0, Integer.MAX_VALUE);
        assertInvalid(response(11, 0, 1, false, record));
    }

    private static void assertDecoded(MqPullResp resp) {
        assertEquals(11, resp.queueId);
        assertEquals(100, resp.fromSeq);
        assertEquals(2, resp.count);
        assertFalse(resp.truncated);
        assertEquals(2, resp.records.size());
        DtMsg m0 = resp.records.get(0);
        assertEquals(11, m0.queueId);
        assertEquals(100, m0.seq);
        assertEquals(0x123456789ABL, m0.timestamp);
        assertArrayEquals(HEADER, m0.header);
        assertArrayEquals(new byte[]{1, 2, 3}, m0.body);
        DtMsg m1 = resp.records.get(1);
        assertEquals(11, m1.queueId);
        assertEquals(101, m1.seq);
        assertEquals(0x23456789ABCL, m1.timestamp);
        assertArrayEquals(new byte[0], m1.header);
        assertArrayEquals(new byte[]{4, 5}, m1.body);
    }

    private static MqPullResp decode(byte[] data, int chunkSize) {
        DecodeContext context = CodecTestUtil.decodeContext();
        DecoderCallback<MqPullResp> callback = context.toDecoderCallback(new MqPullRespCallback());
        Decoder decoder = new Decoder();
        decoder.prepareNext(context, callback);
        MqPullResp result = null;
        int pos = 0;
        do {
            int len = Math.min(chunkSize, data.length - pos);
            ByteBuffer buf = ByteBuffer.wrap(data, pos, len).slice();
            result = (MqPullResp) decoder.decode(buf, data.length, pos);
            pos += len;
        } while (pos < data.length);
        assertTrue(decoder.isFinished());
        return result;
    }

    private static MqPullResp decodeSplit(byte[] data, int split) {
        DecodeContext context = CodecTestUtil.decodeContext();
        DecoderCallback<MqPullResp> callback = context.toDecoderCallback(new MqPullRespCallback());
        Decoder decoder = new Decoder();
        decoder.prepareNext(context, callback);
        ByteBuffer first = ByteBuffer.wrap(data, 0, split).slice();
        decoder.decode(first, data.length, 0);
        ByteBuffer second = ByteBuffer.wrap(data, split, data.length - split).slice();
        MqPullResp result = (MqPullResp) decoder.decode(second, data.length, split);
        assertTrue(decoder.isFinished());
        return result;
    }

    private static byte[] response(long queueId, long fromSeq, int count, boolean truncated, byte[]... records) {
        DtMq.MqPullResp.Builder builder = DtMq.MqPullResp.newBuilder()
                .setQueueId(queueId)
                .setFromSeq(fromSeq)
                .setCount(count)
                .setTruncated(truncated);
        if (records.length > 0) {
            builder.setRecords(ByteString.copyFrom(concat(records)));
        }
        return builder.build().toByteArray();
    }

    private static byte[] record(long queueId, long timestamp, byte[] header, byte[] body) {
        int headerLen = header == null ? 0 : header.length;
        int bodyLen = body == null ? 0 : body.length;
        int totalLen = LogHeader.computeTotalLen(headerLen, bodyLen);
        ByteBuffer buf = ByteBuffer.allocate(totalLen);
        buf.position(LogHeader.ITEM_HEADER_SIZE);
        if (headerLen > 0) {
            buf.put(header);
            CRC32C crc = new CRC32C();
            crc.update(header, 0, headerLen);
            buf.putInt((int) crc.getValue());
        }
        if (bodyLen > 0) {
            buf.put(body);
            CRC32C crc = new CRC32C();
            crc.update(body, 0, bodyLen);
            buf.putInt((int) crc.getValue());
        }
        LogHeader logHeader = new LogHeader();
        logHeader.totalLen = totalLen;
        logHeader.bizHeaderLen = headerLen;
        logHeader.bodyLen = bodyLen;
        logHeader.type = LogHeader.TYPE_NORMAL;
        logHeader.bizType = 1;
        logHeader.timestamp = timestamp;
        logHeader.term = 1;
        logHeader.index = 1;
        logHeader.bizKey = queueId;
        logHeader.writeTo(buf, 0);
        CRC32C crc = new CRC32C();
        RaftUtil.updateCrc(crc, buf, 0, LogHeader.ITEM_HEADER_SIZE - 4);
        buf.putInt(LogHeader.ITEM_HEADER_SIZE - 4, (int) crc.getValue());
        return buf.array();
    }

    private static byte[] concat(byte[]... arrays) {
        int len = 0;
        for (byte[] array : arrays) {
            len += array.length;
        }
        byte[] result = new byte[len];
        int pos = 0;
        for (byte[] array : arrays) {
            System.arraycopy(array, 0, result, pos, array.length);
            pos += array.length;
        }
        return result;
    }
}
