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

import com.github.dtprj.dongting.codec.PbParser;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.dtmq.proto.DtMq;
import com.github.dtprj.dongting.util.CodecTestUtil;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqPullReqTest {
    @Test
    void testFullBuffer() throws Exception {
        MqPullReq req = buildReq();
        ByteBuffer buf = CodecTestUtil.fullBufferEncode(req);
        DtMq.MqPullReq pb = DtMq.MqPullReq.parseFrom(buf);
        assertEquals(req.groupId, pb.getGroupId());
        assertEquals(req.queueId, pb.getQueueId());
        assertEquals(req.fromSeq, pb.getFromSeq());
        assertEquals(req.limit, pb.getLimit());
        assertEquals(req.bytesLimit, pb.getBytesLimit());
        assertEquals(req.waitMillis, pb.getWaitMillis());
        assertTrue(pb.getLeaderOnly());
        assertReq(req, CodecTestUtil.fullBufferDecode(
                ByteBuffer.wrap(pb.toByteArray()), new MqPullReqCallback()));
    }

    @Test
    void testSmallBuffer() {
        MqPullReq req = buildReq();
        assertReq(req, (MqPullReq) CodecTestUtil.smallBufferEncodeAndParse(req, new MqPullReqCallback()));
    }

    @Test
    void testFragmentedProtobufDecode() {
        for (long fromSeq : new long[]{0, Long.MAX_VALUE}) {
            MqPullReq req = new MqPullReq(7, Long.MAX_VALUE, fromSeq, 1000, 2048, 0);
            req.leaderOnly = true;
            byte[] data = DtMq.MqPullReq.newBuilder()
                    .setGroupId(req.groupId)
                    .setQueueId(req.queueId)
                    .setFromSeq(req.fromSeq)
                    .setLimit(req.limit)
                    .setBytesLimit(req.bytesLimit)
                    .setWaitMillis(req.waitMillis)
                    .setLeaderOnly(req.leaderOnly)
                    .build().toByteArray();
            PbParser parser = new PbParser();
            parser.prepareNext(CodecTestUtil.decodeContext(), new MqPullReqCallback(), data.length);
            MqPullReq decoded = null;
            for (int i = 0; i < data.length; i++) {
                decoded = (MqPullReq) parser.parse(ByteBuffer.wrap(data, i, 1).slice());
            }
            assertTrue(parser.isFinished());
            assertReq(req, decoded);
        }
    }

    private static void assertReq(MqPullReq expected, MqPullReq actual) {
        assertEquals(expected.groupId, actual.groupId);
        assertEquals(expected.queueId, actual.queueId);
        assertEquals(expected.fromSeq, actual.fromSeq);
        assertEquals(expected.limit, actual.limit);
        assertEquals(expected.bytesLimit, actual.bytesLimit);
        assertEquals(expected.waitMillis, actual.waitMillis);
        assertEquals(expected.leaderOnly, actual.leaderOnly);
    }

    private static MqPullReq buildReq() {
        MqPullReq req = new MqPullReq(7, 11, 100, 1000, 2048, 3000);
        req.leaderOnly = true;
        return req;
    }
}
