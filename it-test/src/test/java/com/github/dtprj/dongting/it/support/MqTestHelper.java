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
package com.github.dtprj.dongting.it.support;

import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqPullResp;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Expected MQ messages, page verification and read-back helpers shared by integration tests.
 *
 * @author huangli
 */
public class MqTestHelper {
    private final int groupId;
    private final int pageLimit;
    private final int bytesLimit;
    private final Map<Long, List<ExpectedMessage>> queues = new LinkedHashMap<>();

    public MqTestHelper(int groupId, int pageLimit, int bytesLimit) {
        this.groupId = groupId;
        this.pageLimit = pageLimit;
        this.bytesLimit = bytesLimit;
    }

    public void add(long queueId, byte[] header, byte[] body) {
        List<ExpectedMessage> queue = queues.computeIfAbsent(queueId, k -> new ArrayList<>());
        queue.add(new ExpectedMessage(queueId, queue.size(), header, body));
    }

    public void sendSync(MqClient client, long queueId, byte[] header, byte[] body) {
        client.send(groupId, new DtMsg(queueId, header, body));
        add(queueId, header, body);
    }

    public void readAllQueues(MqClient client) {
        for (long queueId : new ArrayList<>(queues.keySet())) {
            readQueue(client, queueId);
        }
    }

    public void readQueue(MqClient client, long queueId) {
        List<ExpectedMessage> expected = expected(queueId);
        long cursor = 0;
        while (cursor < expected.size()) {
            MqPullResp page = client.pull(groupId, queueId, cursor, pageLimit, bytesLimit, 0);
            verifyPage(page, queueId, cursor);
            assertTrue(page.count > 0, "Empty page with messages remaining, queueId=" + queueId
                    + ", cursor=" + cursor);
            cursor = page.fromSeq + page.count;
        }
        MqPullResp end = client.pull(groupId, queueId, cursor, pageLimit, bytesLimit, 0);
        verifyPage(end, queueId, cursor);
        assertEquals(0, end.count);
    }

    public void verifyPage(MqPullResp resp, long queueId, long cursor) {
        List<ExpectedMessage> expected = expected(queueId);
        assertEquals(queueId, resp.queueId);
        assertEquals(cursor, resp.fromSeq);
        assertEquals(resp.count, resp.records.size());
        assertEquals(expected.size() - 1L, resp.maxSeq);
        assertFalse(resp.truncated);
        assertTrue(resp.count <= pageLimit);
        for (int i = 0; i < resp.count; i++) {
            long seq = cursor + i;
            ExpectedMessage expectedMessage = expected.get((int) seq);
            DtMsg record = resp.records.get(i);
            assertEquals(queueId, record.queueId);
            assertEquals(seq, record.seq);
            if (expectedMessage.header == null || expectedMessage.header.length == 0) {
                assertTrue(record.header == null || record.header.length == 0);
            } else {
                assertArrayEquals(expectedMessage.header, record.header);
            }
            assertArrayEquals(expectedMessage.body, record.body);
            if (expectedMessage.timestamp < 0) {
                expectedMessage.timestamp = record.timestamp;
            } else {
                assertEquals(expectedMessage.timestamp, record.timestamp);
            }
        }
    }

    private List<ExpectedMessage> expected(long queueId) {
        return queues.getOrDefault(queueId, List.of());
    }

    public static byte[] data(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) (seed + i * 31);
        }
        return bytes;
    }

    private static final class ExpectedMessage {
        final long queueId;
        final long seq;
        final byte[] header;
        final byte[] body;
        long timestamp = -1;

        ExpectedMessage(long queueId, long seq, byte[] header, byte[] body) {
            this.queueId = queueId;
            this.seq = seq;
            this.header = header;
            this.body = body;
        }
    }
}
