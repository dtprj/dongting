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
package com.github.dtprj.dongting.demos.mqclient;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqPullResp;

import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Send messages and pull them in batches. Start the default server with ./bin/start-dongting.sh first.
 */
public class SendAndPullDemo {
    private static final int GROUP_ID = 2;
    private static final long QUEUE_ID = 1;

    public static void main(String[] args) {
        MqClient mq = new MqClient();
        mq.start();
        try {
            mq.getRaftClient().clientAddNode("1,127.0.0.1:9332");
            mq.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, new int[]{1});

            // Skip earlier runs. An empty queue has maxSeq = -1, so its first message has seq = 0.
            long nextSeq = mq.pull(GROUP_ID, QUEUE_ID, 0, 1, 65536, 0).maxSeq + 1;
            byte[] header = "order-42".getBytes(UTF_8);
            mq.send(GROUP_ID, new DtMsg(QUEUE_ID, header, "created".getBytes(UTF_8)));
            mq.send(GROUP_ID, new DtMsg(QUEUE_ID, header, "paid".getBytes(UTF_8)));
            mq.send(GROUP_ID, new DtMsg(QUEUE_ID, header, "shipped".getBytes(UTF_8)));

            MqPullResp batch;
            do {
                batch = mq.pull(GROUP_ID, QUEUE_ID, nextSeq, 2, 65536, 0);
                System.out.println("Pulled " + batch.count + " messages from seq=" + batch.fromSeq);
                for (DtMsg msg : batch.records) {
                    System.out.println("  seq=" + msg.seq + ", header=" + new String(msg.header, UTF_8)
                            + ", body=" + new String(msg.body, UTF_8));
                }
                nextSeq = batch.fromSeq + batch.count;
            } while (nextSeq <= batch.maxSeq);
        } finally {
            mq.stop(new DtTime(3, TimeUnit.SECONDS));
        }
    }
}
