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
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;

import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Run after MqDemoServer. Each run appends five more messages to the queue.
 */
public class MqDemoProducer implements GroupId {
    static final long QUEUE_ID = 1;

    public static void main(String[] args) {
        MqClient mq = new MqClient();
        mq.start();
        try {
            mq.getRaftClient().clientAddNode("1,127.0.0.1:5001");
            mq.getRaftClient().getGroupInfoManager().addOrUpdateGroup(DTMQ_MESSAGES, new int[]{1});
            for (int i = 1; i <= 5; i++) {
                String body = "message " + i;
                mq.send(DTMQ_MESSAGES, new DtMsg(QUEUE_ID, null, body.getBytes(UTF_8)));
                System.out.println("Sent " + body);
            }
        } finally {
            mq.stop(new DtTime(3, TimeUnit.SECONDS));
        }
    }
}
