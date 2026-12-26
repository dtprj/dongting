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
package com.github.dtprj.dongting.dtmq;

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.TestUtil;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

class MqClientTest {
    private final NetException failure = new NetException("rpc failed");
    private DtTime rpcTimeout;
    private final RaftClient raft = new RaftClient() {
        @Override
        public <T> void sendRequest(Integer groupId, WritePacket request, DecoderCallbackCreator<T> decoder,
                                    DtTime timeout, RpcCallback<T> callback) {
            rpcTimeout = timeout;
            callback.call(null, failure);
        }
    };
    private MqClient client;

    @BeforeEach
    void setUp() {
        MqClientConfig config = new MqClientConfig();
        config.maxHeaderSize = 2;
        config.maxBodySize = 4;
        client = new MqClient(config, raft);
        raft.getConfig().rpcTimeoutMillis = tick(500);
        raft.start();
        client.start();
    }

    @AfterEach
    void tearDown() {
        TestUtil.stop(client, raft);
    }

    @Test
    void testSendLimits() {
        CallbackFuture<Void> result = new CallbackFuture<>();
        assertThrows(IllegalArgumentException.class,
                () -> client.send(1, new DtMsg(1, null, new byte[0]), result));
        assertThrows(IllegalArgumentException.class,
                () -> client.send(1, new DtMsg(1, new byte[3], new byte[1]), result));
        assertThrows(IllegalArgumentException.class,
                () -> client.send(1, new DtMsg(1, null, new byte[5]), result));
        assertFalse(result.isDone());

        client.send(1, new DtMsg(1, new byte[2], new byte[4]), result);
        assertSame(failure, assertThrows(CompletionException.class, () -> result.getNow(null)).getCause());
    }

    @Test
    void testLongPollTimeout() {
        long waitMillis = tick(200);
        CallbackFuture<MqPullResp> result = new CallbackFuture<>();
        client.pull(1, 11, 0, 10, 1024, waitMillis, result);
        assertEquals(raft.getConfig().rpcTimeoutMillis + waitMillis, rpcTimeout.getTimeout(TimeUnit.MILLISECONDS));
        assertSame(failure, assertThrows(CompletionException.class, () -> result.getNow(null)).getCause());

        client.pull(1, 11, 0, 10, 1024, Long.MAX_VALUE, new CallbackFuture<>());
        assertEquals(Long.MAX_VALUE, rpcTimeout.getTimeout(TimeUnit.NANOSECONDS));
    }

    @Test
    void testStopWithSharedRaftClient() {
        client.stop(new DtTime(tick(1000), TimeUnit.MILLISECONDS));
        assertEquals(RaftClient.STATUS_RUNNING, raft.getStatus());
        assertThrows(IllegalStateException.class, () -> client.send(1, new DtMsg(1, null, new byte[1])));
        assertThrows(IllegalStateException.class, () -> client.pull(1, 11, 0, 1, 1024, 0));
    }
}
