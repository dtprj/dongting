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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.LifeCircle;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.raft.RaftClientConfig;
import com.github.dtprj.dongting.test.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Creates and owns all business clients of one stress test run.
 *
 * @author huangli
 */
public class StressClients {
    private static final Logger log = LoggerFactory.getLogger(StressClients.class);

    private final List<LifeCircle> clients = new CopyOnWriteArrayList<>();

    public <T extends LifeCircle> T add(T client) {
        clients.add(client);
        return client;
    }

    public KvClient createKvClient(String name, UUID uuid, int groupId, int[] serverNodeIds) {
        KvClient client = new KvClient(new KvClientConfig(), new RaftClientConfig(), new NioClientConfig(name));
        NioClient nioClient = client.getRaftClient().getNioClient();
        setUuid(nioClient, uuid);
        add(client);
        client.start();
        client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(serverNodeIds));
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(groupId, serverNodeIds);
        return client;
    }

    public MqClient createMqClient(String name, UUID uuid, int groupId, int[] serverNodeIds) {
        MqClient client = new MqClient(new MqClientConfig(), new RaftClientConfig(), new NioClientConfig(name));
        NioClient nioClient = client.getRaftClient().getNioClient();
        setUuid(nioClient, uuid);
        add(client);
        client.start();
        client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(serverNodeIds));
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(groupId, serverNodeIds);
        return client;
    }

    public void closeAll() {
        RuntimeException first = null;
        for (int i = clients.size() - 1; i >= 0; i--) {
            LifeCircle client = clients.get(i);
            try {
                client.stop(new DtTime(Tick.tick(5), TimeUnit.SECONDS));
            } catch (Throwable e) {
                log.warn("Failed to stop stress client", e);
                if (first == null) {
                    first = e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e);
                }
            }
        }
        clients.clear();
        if (first != null) {
            throw first;
        }
    }

    private static final Field uuid1;
    private static final Field uuid2;

    static {
        try {
            uuid1 = NioClient.class.getDeclaredField("uuid1");
            uuid2 = NioClient.class.getDeclaredField("uuid2");
            uuid1.setAccessible(true);
            uuid2.setAccessible(true);
        } catch (NoSuchFieldException e) {
            throw new RuntimeException(e);
        }
    }

    private static void setUuid(NioClient client, UUID uuid) {
        try {
            uuid1.set(client, uuid.getMostSignificantBits());
            uuid2.set(client, uuid.getLeastSignificantBits());
        } catch (IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }
}
