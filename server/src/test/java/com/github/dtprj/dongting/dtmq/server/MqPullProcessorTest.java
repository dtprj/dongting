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

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqClientConfig;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.dtmq.codec.MqPullRespCallback;
import com.github.dtprj.dongting.dtmq.proto.DtMq;
import com.github.dtprj.dongting.net.ByteBufferWritePacket;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcFuture;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftClientConfig;
import com.github.dtprj.dongting.raft.server.RaftCallback;
import com.github.dtprj.dongting.raft.server.RaftGroupConfig;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftInput;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.raft.server.ServerTestBase;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.raft.test.TestUtil;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.raft.impl.RaftTaskTest.buildTestReqDataDirect;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

class MqPullProcessorTest extends ServerTestBase {
    @Override
    protected void config(RaftGroupConfig config) {
        config.mqIdxItemsPerFile = 256;
    }

    @Override
    protected StateMachine createStateMachine(RaftGroupConfigEx config) {
        MqServerConfig mqConfig = new MqServerConfig();
        mqConfig.maxPullLimit = 1;
        mqConfig.maxPullBytesLimit = 100;
        return new DtMQ(config, mqConfig);
    }

    @Test
    void testPullRpc() throws Exception {
        startAfterCreate = false;
        ServerInfo server = createServer(1, replicateServers(1), "1", "");
        NioClient client = new NioClient(new NioClientConfig());
        try {
            MqServerUtil.initMqServer(server.raftServer);
            server.raftServer.start();
            waitStart(server);
            client.start();
            Peer peer = client.addPeer(new HostPort("127.0.0.1", servicePort(1)))
                    .get(tick(3000), TimeUnit.MILLISECONDS);
            DtMQ mq = (DtMQ) server.group.getStateMachine();

            int bodySize = RaftServerConfig.GATHERING_WRITE_THRESHOLD;
            append(server, 11, bodySize);
            append(server, 11, 32);
            MqPullResp first = response(send(client, peer, request(11, 0, 0)));
            assertEquals(11, first.queueId);
            assertEquals(1, first.count);
            assertEquals(0, first.fromSeq);
            assertEquals(1, first.maxSeq);
            assertTrue(first.readyForLocalRead);
            assertEquals(1, first.records.size());
            assertEquals(0, first.records.get(0).seq);
            assertEquals(0, first.records.get(0).header.length);
            assertEquals(bodySize, first.records.get(0).body.length);

            long cursor = first.fromSeq + first.count;
            MqPullResp second = response(send(client, peer,
                    request(11, cursor, 0).toBuilder().setBytesLimit(1).build()));
            assertEquals(1, second.count);
            assertEquals(1, second.fromSeq);
            assertEquals(1, second.records.size());
            assertEquals(1, second.records.get(0).seq);
            assertEquals(32, second.records.get(0).body.length);

            CompletableFuture<ReadPacket<MqPullResp>> waiting = send(client, peer, request(22, 0, tick(20_000)));
            WaitUtil.waitUtil(() -> mq.waitingPulls.get(22) != null, server.gc.fiberGroup.getExecutor());
            assertFalse(waiting.isDone());
            append(server, 22, 32);
            assertEquals(1, response(waiting).count);
            assertEquals(0, response(send(client, peer, request(22, 1, tick(10)))).count);

            assertError(send(client, peer, request(11, 0, 0).toBuilder().setLimit(0).build()), CmdCodes.CLIENT_ERROR);
            assertError(send(client, peer, request(11, 0, 0).toBuilder().setGroupId(-1).build()), CmdCodes.CLIENT_ERROR);
            assertError(send(client, peer, request(0, 0, 0)), CmdCodes.CLIENT_ERROR);
            assertError(send(client, peer, request(11, -1, 0)), CmdCodes.CLIENT_ERROR);

            send(client, peer, request(22, 1, tick(20_000)));
            WaitUtil.waitUtil(() -> mq.waitingPulls.get(22) != null, server.gc.fiberGroup.getExecutor());
            client.disconnect(peer).get(tick(3000), TimeUnit.MILLISECONDS);
            // channel close is checked lazily: data arrival wakes the parked pull and cancels it
            append(server, 22, 32);
            WaitUtil.waitUtil(() -> mq.activePulls.isEmpty() && mq.waitingPulls.size() == 0,
                    server.gc.fiberGroup.getExecutor());
        } finally {
            TestUtil.stop(client);
            waitStop(server);
        }
    }

    @Test
    void testFollowerPull() throws Exception {
        startAfterCreate = false;
        String servers = replicateServers(1, 2, 3);
        ServerInfo[] all = {createServer(1, servers, "1,2,3", ""),
                createServer(2, servers, "1,2,3", ""), createServer(3, servers, "1,2,3", "")};
        MqClientConfig config = new MqClientConfig();
        config.leaderOnly = false;
        NioClientConfig nioConfig = new NioClientConfig();
        nioConfig.bizThreads = 1;
        nioConfig.maxOutRequests = 1;
        MqClient client = new MqClient(config, new RaftClientConfig(), nioConfig);
        CompletableFuture<Void> releaseBiz = new CompletableFuture<>();
        try {
            for (ServerInfo server : all) {
                MqServerUtil.initMqServer(server.raftServer);
                server.raftServer.start();
            }
            for (ServerInfo server : all) {
                waitStart(server);
            }
            ServerInfo leader = waitLeaderElectAndGetLeaderId(1, all);
            ServerInfo follower = leader == all[0] ? all[1] : all[0];
            client.start();
            RaftClient raft = client.getRaftClient();
            raft.clientAddNode(serviceServers(leader.nodeId, follower.nodeId));
            Peer peer = raft.getNode(follower.nodeId).peer;
            assertError(send(raft.getNioClient(), peer, request(11, 0, 0)), CmdCodes.NOT_RAFT_LEADER);

            raft.getGroupInfoManager().addOrUpdateGroup(1, new int[]{leader.nodeId});
            assertSame(raft.getNode(leader.nodeId), raft.getGroupInfoManager().fetchReadServer(1)
                    .get(tick(3000), TimeUnit.MILLISECONDS).readServer);
            assertEquals(0, client.pull(1, 11, 0, 1, 100, 0).count);
            assertSame(raft.getNode(leader.nodeId), raft.getGroupInfoManager().getGroup(1).readServer);

            client.send(1, new DtMsg(22, null, new byte[]{1}));
            client.send(1, new DtMsg(22, new byte[]{7, -1}, new byte[]{2, 3}));
            DtMsg onLeader = client.pull(1, 22, 1, 1, 100, 0).records.get(0);
            assertEquals(1, onLeader.seq);
            assertArrayEquals(new byte[]{2, 3}, onLeader.body);

            raft.getGroupInfoManager().addOrUpdateGroup(1, new int[]{leader.nodeId, follower.nodeId});
            assertEquals(-1, client.pull(1, 11, 0, 1, 100, 0).maxSeq);
            assertSame(raft.getNode(leader.nodeId), raft.getGroupInfoManager().getGroup(1).readServer);

            raft.getGroupInfoManager().addOrUpdateGroup(1, new int[]{follower.nodeId});
            CallbackFuture<MqPullResp> result = new CallbackFuture<>();
            // The selected follower may not have applied the second message yet.
            client.pull(1, 22, 1, 1, 100, tick(1000), result);
            MqPullResp replica = result.get(tick(3000), TimeUnit.MILLISECONDS);
            assertSame(raft.getNode(follower.nodeId), raft.getGroupInfoManager().getGroup(1).readServer);
            assertEquals(1, replica.count);
            assertEquals(1, replica.maxSeq);
            DtMsg onFollower = replica.records.get(0);
            assertEquals(onLeader.seq, onFollower.seq);
            assertEquals(onLeader.timestamp, onFollower.timestamp);
            assertArrayEquals(onLeader.header, onFollower.header);
            assertArrayEquals(onLeader.body, onFollower.body);

            raft.getGroupInfoManager().addOrUpdateGroup(1, new int[]{leader.nodeId, follower.nodeId});
            // Neither failure feedback nor the next synchronous pull can depend on the sole biz thread.
            raft.executeInBizExecutor(releaseBiz::join);
            CompletableFuture.runAsync(() -> follower.group.raftStatus.initFailed = true,
                    follower.gc.fiberGroup.getExecutor()).get(tick(3000), TimeUnit.MILLISECONDS);
            try {
                assertFalse(client.pull(1, 11, 0, 1, 100, 0).readyForLocalRead);
                assertNull(raft.getGroupInfoManager().getGroup(1).readServer);
            } finally {
                CompletableFuture.runAsync(() -> follower.group.raftStatus.initFailed = false,
                        follower.gc.fiberGroup.getExecutor()).get(tick(3000), TimeUnit.MILLISECONDS);
            }
            // The follower is ready again, but the recent failure makes the next lookup prefer the leader.
            assertTrue(client.pull(1, 11, 0, 1, 100, 0).readyForLocalRead);
            assertSame(raft.getNode(leader.nodeId), raft.getGroupInfoManager().getGroup(1).readServer);
        } finally {
            releaseBiz.complete(null);
            TestUtil.stop(client);
            for (ServerInfo server : all) {
                waitStop(server);
            }
        }
    }

    private DtMq.MqPullReq request(long queueId, long seq, long waitMillis) {
        return DtMq.MqPullReq.newBuilder().setGroupId(1).setQueueId(queueId).setFromSeq(seq)
                .setLimit(Integer.MAX_VALUE).setBytesLimit(Integer.MAX_VALUE).setWaitMillis(waitMillis)
                .setLeaderOnly(true).build();
    }

    private CompletableFuture<ReadPacket<MqPullResp>> send(NioClient client, Peer peer, DtMq.MqPullReq req) {
        ByteBufferWritePacket packet = new ByteBufferWritePacket(ByteBuffer.wrap(req.toByteArray()));
        packet.command = Commands.DTMQ_PULL;
        RpcFuture<MqPullResp> result = new RpcFuture<>();
        client.sendRequest(peer, packet, ctx -> ctx.toDecoderCallback(new MqPullRespCallback()),
                new DtTime(tick(30_000), TimeUnit.MILLISECONDS), result);
        return result;
    }

    private MqPullResp response(CompletableFuture<ReadPacket<MqPullResp>> future) throws Exception {
        return future.get(tick(3000), TimeUnit.MILLISECONDS).getBody();
    }

    private void assertError(CompletableFuture<ReadPacket<MqPullResp>> future, int code) {
        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> future.get(tick(3000), TimeUnit.MILLISECONDS));
        assertEquals(code, assertInstanceOf(NetCodeException.class, ex.getCause()).getCode());
    }

    private void append(ServerInfo server, long queueId, int bodySize) throws Exception {
        RaftReqData data = buildTestReqDataDirect(LogHeader.TYPE_NORMAL, 1, null, new byte[bodySize]);
        data.bizKey = queueId;
        CompletableFuture<Void> done = new CompletableFuture<>();
        server.group.submitLinearTask(RaftInput.create(data, null, null,
                new DtTime(tick(3000), TimeUnit.MILLISECONDS), false, new RaftCallback() {
                    @Override
                    public void success(long raftIndex, Object result) {
                        done.complete(null);
                    }

                    @Override
                    public void fail(Throwable ex) {
                        done.completeExceptionally(ex);
                    }
                }));
        done.get(tick(3000), TimeUnit.MILLISECONDS);
    }
}
