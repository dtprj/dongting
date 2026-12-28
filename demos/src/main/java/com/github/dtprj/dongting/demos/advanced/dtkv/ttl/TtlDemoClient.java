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
package com.github.dtprj.dongting.demos.advanced.dtkv.ttl;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.demos.advanced.GroupId;
import com.github.dtprj.dongting.demos.advanced.base.DemoClientBase;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;

import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
public class TtlDemoClient extends DemoClientBase implements GroupId {

    public static void main(String[] args) throws Exception {
        String servers = "1,127.0.0.1:5001"; // serverId,ip:servicePort
        KvClient kvClient = new KvClient();
        kvClient.start();
        kvClient.getRaftClient().clientAddNode(servers);
        kvClient.getRaftClient().getGroupInfoManager().addOrUpdateGroup(DTKV_TTL, new int[]{1});

        System.out.println("--------------------------------------------");

        System.out.println("put tempKey1 with value tempValue1");
        long ttlMillis = 3000;
        kvClient.putTemp(DTKV_TTL, "tempKey1".getBytes(), "tempValue1".getBytes(), ttlMillis);

        KvNode node = kvClient.get(DTKV_TTL, "tempKey1".getBytes());
        System.out.println("get tempKey1, value=" + new String(node.data));

        System.out.println("sleep 5000 millis");
        Thread.sleep(5000);

        node = kvClient.get(DTKV_TTL, "tempKey1".getBytes());
        System.out.println("get tempKey1, value=" + (node == null ? "null" : new String(node.data)));

        System.out.println("--------------------------------------------");

        // System.exit(0);
        kvClient.stop(new DtTime(3, TimeUnit.SECONDS));
    }
}
