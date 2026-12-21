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
package com.github.dtprj.dongting.dtkv.server;

import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.dtkv.DistributedLockImpl;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvReq;
import com.github.dtprj.dongting.dtkv.LockManager;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftClientConfig;
import com.github.dtprj.dongting.raft.server.ServerTestBase;
import com.github.dtprj.dongting.util.MockRuntimeException;
import org.junit.jupiter.api.BeforeEach;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.test.Tick.tick;

/**
 * @author huangli
 */
public class ServerClientLockTest {
    protected static int groupId;
    protected static String serviceServersStr;
    protected static Server server;
    protected static Client client1;
    protected static KvClient client2;

    protected static class Server extends ServerTestBase {
        ServerInfo s1;

        public void startServers() throws Exception {
            String servers = replicateServers(1);
            String members = "1";
            String observers = "";
            ServerClientLockTest.serviceServersStr = serviceServers(1);

            s1 = createServer(1, servers, members, observers);
            waitStart(s1);
            waitLeaderElectAndGetLeaderId(groupId, s1);
            ServerClientLockTest.groupId = groupId;
        }

        public void stopServers() {
            waitStop(s1);
        }
    }

    protected static void setupServerClient() throws Exception {
        server = new Server();
        server.startServers();
        NioClientConfig config = new NioClientConfig();
        config.bizThreads = 1;
        config.maxOutRequests = 1;
        config.maxInBytes = 1;
        KvClientConfig c = new KvClientConfig();
        c.autoRenewalRetryMillis = new long[]{tick(5), tick(50)};
        client1 = new Client(c, new RaftClientConfig(), config);
        startClient(client1);
        client2 = new KvClient();
        startClient(client2);
    }

    @BeforeEach
    void resetMock() {
        client1.offline = false;
        client1.failNextRpc = false;
        client1.dropNextRpc = false;
        client1.droppedRpc = null;
        client1.delayedPush = null;
        client1.unlockCount = 0;
        client1.renewCount = 0;
    }

    protected static class Client extends KvClient {

        protected volatile boolean offline;
        protected volatile boolean failNextRpc;
        protected volatile boolean dropNextRpc;
        protected volatile Runnable droppedRpc;
        protected volatile CompletableFuture<Runnable> delayedPush;
        protected volatile int unlockCount;
        protected volatile int renewCount;

        public Client(KvClientConfig kvClientConfig, RaftClientConfig raftClientConfig, NioClientConfig nioClientConfig) {
            super(kvClientConfig, raftClientConfig, nioClientConfig);
        }

        @Override
        protected LockManager createLockManager() {
            return new LockManager(this) {
                @Override
                protected void processLockPush(int groupId, KvReq req, int bizCode) {
                    CompletableFuture<Runnable> f = delayedPush;
                    if (f == null) {
                        super.processLockPush(groupId, req, bizCode);
                    } else {
                        f.complete(() -> super.processLockPush(groupId, req, bizCode));
                    }
                }

                @Override
                protected DistributedLockImpl createLockImpl(int groupId, ByteArray key, Runnable expireListener) {
                    return new DistributedLockImpl(this, groupId, key, expireListener) {
                        @Override
                        protected void sendRpc(WritePacket packet, RpcCallback<Void> callback) {
                            if (packet.command == Commands.DTKV_UNLOCK) {
                                unlockCount++;
                            }
                            if (offline) {
                                throw new MockRuntimeException();
                            } else if (failNextRpc) {
                                failNextRpc = false;
                                FutureCallback.callFail(callback, new MockRuntimeException());
                            } else if (dropNextRpc) {
                                droppedRpc = () -> sendRpc(packet, callback);
                                dropNextRpc = false;
                            } else {
                                if (packet.command == Commands.DTKV_RENEW_LOCK) {
                                    renewCount++;
                                }
                                super.sendRpc(packet, callback);
                            }
                        }
                    };
                }
            };
        }
    }

    protected static void startClient(KvClient client) {
        client.start();
        client.getRaftClient().clientAddNode(serviceServersStr);
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(groupId, new int[]{1});
    }

    protected static void stopServerClient() {
        stopClient(client1);
        stopClient(client2);
        server.stopServers();
    }

    protected static void stopClient(KvClient client) {
        if (client != null) {
            client.stop(new DtTime(1, TimeUnit.SECONDS));
        }
    }

}
