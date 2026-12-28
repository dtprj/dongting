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
package com.github.dtprj.dongting.demos.advanced.dtmq;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.demos.advanced.GroupId;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.raft.RaftClient;

import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.demos.advanced.dtmq.MqDemoProducer.QUEUE_ID;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Run one consumer at a time. Restart it to resume from the next sequence stored in DtKV.
 */
public class MqDemoConsumer implements GroupId {
    public static void main(String[] args) {
        KvClient kv = new KvClient();
        RaftClient raft = kv.getRaftClient();
        MqClient mq = new MqClient(new MqClientConfig(), raft);
        kv.start();
        try {
            mq.start();
            raft.clientAddNode("1,127.0.0.1:5001");
            raft.getGroupInfoManager().addOrUpdateGroup(DTMQ_MESSAGES, new int[]{1});
            raft.getGroupInfoManager().addOrUpdateGroup(DTKV_OFFSETS, new int[]{1});
            consume(mq, kv);
        } finally {
            DtTime timeout = new DtTime(3, TimeUnit.SECONDS);
            mq.stop(timeout);
            kv.stop(timeout); // KvClient owns the shared RaftClient
        }
    }

    private static void consume(MqClient mq, KvClient kv) {
        byte[] key = ("consumer1-queue-" + QUEUE_ID).getBytes(UTF_8);
        KvNode offset = kv.get(DTKV_OFFSETS, key);
        long nextSeq = offset == null ? 0 : Long.parseLong(new String(offset.data, UTF_8));
        System.out.println("Starting at seq=" + nextSeq);
        while (true) {
            MqPullResp batch = mq.pull(DTMQ_MESSAGES, QUEUE_ID, nextSeq, 2, 65536, 0);
            if (batch.truncated) {
                System.out.println("Offset expired, resuming at seq=" + batch.fromSeq);
            } else if (batch.count == 0) {
                System.out.println("Caught up, next seq=" + nextSeq);
                return;
            }
            for (DtMsg msg : batch.records) {
                System.out.println("Consumed seq=" + msg.seq + ", body=" + new String(msg.body, UTF_8));
            }
            // A crash before saving the offset can replay this batch.
            nextSeq = batch.fromSeq + batch.count;
            kv.put(DTKV_OFFSETS, key, Long.toString(nextSeq).getBytes(UTF_8));
        }
    }
}
