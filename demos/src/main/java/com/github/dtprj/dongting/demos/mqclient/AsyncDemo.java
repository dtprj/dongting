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

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqPullResp;

import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Asynchronous long polling and sending. Start the default server with ./bin/start-dongting.sh first.
 */
public class AsyncDemo {
    private static final int GROUP_ID = 2;
    private static final long QUEUE_ID = 2;

    public static void main(String[] args) throws Exception {
        MqClient mq = new MqClient();
        mq.start();
        try {
            mq.getRaftClient().clientAddNode("1,127.0.0.1:9332");
            mq.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, new int[]{1});

            long nextSeq = mq.pull(GROUP_ID, QUEUE_ID, 0, 1, 65536, 0).maxSeq + 1;
            System.out.println("Waiting up to 5 seconds for seq=" + nextSeq);
            CallbackFuture<MqPullResp> pulled = new CallbackFuture<>();
            mq.pull(GROUP_ID, QUEUE_ID, nextSeq, 1, 65536, 5000, pulled);

            CallbackFuture<Void> sent = new CallbackFuture<>();
            mq.send(GROUP_ID, new DtMsg(QUEUE_ID, null, "Hello DtMQ!".getBytes(UTF_8)), sent);
            sent.get();
            MqPullResp batch = pulled.get();
            if (batch.count == 0) {
                System.out.println("No message received");
            } else {
                DtMsg msg = batch.records.get(0);
                System.out.println("Received seq=" + msg.seq + ", body=" + new String(msg.body, UTF_8));
            }
        } finally {
            mq.stop(new DtTime(3, TimeUnit.SECONDS));
        }
    }
}
