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

import com.github.dtprj.dongting.buf.Buffers;
import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.buf.SimpleByteBufferPool;
import com.github.dtprj.dongting.buf.SimpleByteBufferPoolConfig;
import com.github.dtprj.dongting.codec.BytesDecoderCallback;
import com.github.dtprj.dongting.codec.CodecException;
import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.PbParser;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.config.DtKv;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtmq.proto.DtMq;
import com.github.dtprj.dongting.net.ByteBufferWritePacket;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.net.Peer;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcFuture;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.impl.DecodeContextEx;
import com.github.dtprj.dongting.raft.server.RaftGroupConfig;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.raft.server.ServerTestBase;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.raft.test.TestUtil;
import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32C;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

class MqSendProcessorTest extends ServerTestBase {
    private static final int KV_GROUP_ID = 2;
    private static final int MAX_BODY = RaftServerConfig.GATHERING_WRITE_THRESHOLD;
    private static final ByteString HEADER = ByteString.copyFrom(new byte[]{7, 0, -1, 3});

    @Override
    protected void config(RaftGroupConfig config) {
        config.mqIdxItemsPerFile = 256;
    }

    @Override
    protected StateMachine createStateMachine(RaftGroupConfigEx config) {
        if (config.groupId == KV_GROUP_ID) {
            return super.createStateMachine(config);
        }
        MqServerConfig mqConfig = new MqServerConfig();
        mqConfig.maxBodySize = MAX_BODY;
        return new DtMQ(config, mqConfig);
    }

    @Test
    void testSendRpcAndValidation() throws Exception {
        startAfterCreate = false;
        ServerInfo server = createServer(1, replicateServers(1), "1", "");
        NioClient client = new NioClient(new NioClientConfig());
        try {
            MqServerUtil.initMqServer(server.raftServer);
            server.raftServer.start();
            server.raftServer.getAllGroupReadyFuture().get(tick(5000), TimeUnit.MILLISECONDS);
            client.start();
            Peer peer = client.addPeer(new HostPort("127.0.0.1", servicePort(1)))
                    .get(tick(3000), TimeUnit.MILLISECONDS);

            DtMq.MqSendReq single = request(11, ByteString.EMPTY, body(32));
            send(client, peer, single);
            assertPull(client, peer, 11, single);

            DtMq.MqSendReq max = request(22, HEADER, body(MAX_BODY));
            send(client, peer, max);
            assertPull(client, peer, 22, max);

            assertSendError(client, peer, request(44, HEADER, body(MAX_BODY + 1)));
            assertSendError(client, peer, request(0, HEADER, body(1)));
            assertRpcError(rpc(client, peer, Commands.DTMQ_SEND,
                    DtMq.MqSendReq.newBuilder().setGroupId(1).build()), CmdCodes.DECODE_ERROR);
            for (int invalidGroupId : new int[]{0, -1}) {
                assertSendError(client, peer, request(33, ByteString.EMPTY, body(16))
                        .toBuilder().setGroupId(invalidGroupId).build());
            }
            checkStateMachineBinding(server, client, peer);

            DtMq.MqSendReq marker = request(33, HEADER, body(1));
            send(client, peer, marker);
            assertPull(client, peer, 33, marker);
            assertPull(client, peer, 44);
        } finally {
            TestUtil.stop(client);
            waitStop(server);
        }
    }

    private void checkStateMachineBinding(ServerInfo server, NioClient client, Peer peer) throws Exception {
        RaftGroupConfig kv = server.gc.raftFactory.createConfig(KV_GROUP_ID, "1", "", "dtkv");
        server.raftServer.addGroup(kv).get(tick(5000), TimeUnit.MILLISECONDS);
        DtTime timeout = new DtTime(tick(5000), TimeUnit.MILLISECONDS);
        server.raftServer.getRaftGroup(KV_GROUP_ID).addGroupReadyListener(timeout)
                .get(tick(5000), TimeUnit.MILLISECONDS);

        DtKv.KvReq get = DtKv.KvReq.newBuilder().setGroupId(groupId).setKey("k").build();
        DtKv.KvReq put = get.toBuilder().setValue(body(1)).build();
        DtKv.WatchReq watch = DtKv.WatchReq.newBuilder().setGroupId(groupId).setSyncAll(true).build();
        assertRpcError(rpc(client, peer, Commands.DTKV_PUT, put), CmdCodes.CLIENT_ERROR);
        assertRpcError(rpc(client, peer, Commands.DTKV_GET, get), CmdCodes.CLIENT_ERROR);
        assertRpcError(rpc(client, peer, Commands.DTKV_SYNC_WATCH, watch), CmdCodes.CLIENT_ERROR);
        PbIntWritePacket kvStatus = new PbIntWritePacket(Commands.DTKV_QUERY_STATUS, groupId);
        assertRpcError(rpc(client, peer, kvStatus), CmdCodes.CLIENT_ERROR);

        DtMq.MqSendReq send = request(11, HEADER, body(1)).toBuilder().setGroupId(KV_GROUP_ID).build();
        DtMq.MqPullReq pull = DtMq.MqPullReq.newBuilder().setGroupId(KV_GROUP_ID).setQueueId(11)
                .setLimit(1).setBytesLimit(1024).build();
        assertSendError(client, peer, send);
        assertRpcError(rpc(client, peer, Commands.DTMQ_PULL, pull), CmdCodes.CLIENT_ERROR);

        rpc(client, peer, new PbIntWritePacket(Commands.RAFT_QUERY_STATUS, groupId))
                .get(tick(5000), TimeUnit.MILLISECONDS);
        DtKv.KvReq validPut = put.toBuilder().setGroupId(KV_GROUP_ID).build();
        ReadPacket<byte[]> resp = rpc(client, peer, Commands.DTKV_PUT, validPut).get(tick(5000), TimeUnit.MILLISECONDS);
        assertEquals(KvCodes.SUCCESS, resp.bizCode);
    }

    @Test
    void testDecodeAbortReleasesBuffers() {
        DtMq.MqSendReq req = request(11, ByteString.EMPTY, body(MAX_BODY));
        byte[] bytes = req.toByteArray();
        try (TrackingBuffers buffers = new TrackingBuffers()) {
            DecodeContext context = new DecodeContextEx(buffers, null);
            PbParser parser = new PbParser();
            parser.prepareNext(context, new MqSendReqCallback(), bytes.length);
            try {
                ByteBuffer partial = ByteBuffer.wrap(bytes);
                partial.limit(bytes.length - MAX_BODY / 2);
                assertNull(parser.parse(partial));
                assertFalse(parser.isFinished());
                assertEquals(1, buffers.borrowed.size());
                for (RefBuffer buffer : buffers.borrowed) {
                    assertFalse(buffer.isReleased());
                }
            } finally {
                context.reset(parser);
            }
            buffers.assertAllReleased();

            // the same DecodeContext must be usable again after an aborted decode
            MqSendReqCallback decoded = decode(context, bytes, bytes.length);
            assertNotNull(decoded.data);
            decoded.clean();
            buffers.assertAllReleased();
        }
    }

    @Test
    void testDecodeRejectsMissingBodySize() {
        byte[] bytes = request(11, HEADER, ByteString.EMPTY).toByteArray();
        try (TrackingBuffers buffers = new TrackingBuffers()) {
            DecodeContext context = new DecodeContextEx(buffers, null);
            assertThrows(CodecException.class, () -> decode(context, bytes, bytes.length));
            buffers.assertAllReleased();
        }
    }

    private static DtMq.MqSendReq request(long queueId, ByteString header, ByteString body) {
        return DtMq.MqSendReq.newBuilder().setGroupId(1)
                .setQueueId(queueId)
                .setHeaderSize(header.size()).setBodySize(body.size())
                .setMsgHeader(header).setMsgBody(body).build();
    }

    private static ByteString body(int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) (i * 31 + 7);
        }
        return ByteString.copyFrom(bytes);
    }

    private MqSendReqCallback decode(DecodeContext context, byte[] bytes, int chunk) {
        PbParser parser = new PbParser();
        parser.prepareNext(context, new MqSendReqCallback(), bytes.length);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        MqSendReqCallback result = null;
        try {
            while (buf.position() < bytes.length) {
                buf.limit(Math.min(buf.position() + chunk, bytes.length));
                result = (MqSendReqCallback) parser.parse(buf);
            }
            assertTrue(parser.isFinished());
            return result;
        } finally {
            context.reset(parser);
        }
    }

    private CompletableFuture<ReadPacket<byte[]>> rpc(NioClient client, Peer peer, int command, MessageLite req) {
        ByteBufferWritePacket packet = new ByteBufferWritePacket(ByteBuffer.wrap(req.toByteArray()));
        packet.command = command;
        return rpc(client, peer, packet);
    }

    private CompletableFuture<ReadPacket<byte[]>> rpc(NioClient client, Peer peer, WritePacket packet) {
        RpcFuture<byte[]> result = new RpcFuture<>();
        client.sendRequest(peer, packet, ctx -> new BytesDecoderCallback(),
                new DtTime(tick(5000), TimeUnit.MILLISECONDS), result);
        return result;
    }

    private void send(NioClient client, Peer peer, DtMq.MqSendReq req) throws Exception {
        rpc(client, peer, Commands.DTMQ_SEND, req).get(tick(5000), TimeUnit.MILLISECONDS);
    }

    private void assertSendError(NioClient client, Peer peer, DtMq.MqSendReq req) {
        assertRpcError(rpc(client, peer, Commands.DTMQ_SEND, req), CmdCodes.CLIENT_ERROR);
    }

    private void assertRpcError(CompletableFuture<?> future, int expectedCode) {
        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> future.get(tick(5000), TimeUnit.MILLISECONDS));
        assertEquals(expectedCode, assertInstanceOf(NetCodeException.class, ex.getCause()).getCode());
    }

    private void assertPull(NioClient client, Peer peer, long queueId,
                            DtMq.MqSendReq... messages) throws Exception {
        DtMq.MqPullReq req = DtMq.MqPullReq.newBuilder().setGroupId(1).setQueueId(queueId)
                .setLimit(Integer.MAX_VALUE).setBytesLimit(Integer.MAX_VALUE).build();
        DtMq.MqPullResp resp = DtMq.MqPullResp.parseFrom(rpc(client, peer, Commands.DTMQ_PULL, req)
                .get(tick(5000), TimeUnit.MILLISECONDS).getBody());
        assertEquals(queueId, resp.getQueueId());
        assertEquals(0, resp.getFromSeq());
        assertEquals(messages.length, resp.getCount());
        assertFalse(resp.getTruncated());
        ByteBuffer records = resp.getRecords().asReadOnlyByteBuffer();
        for (DtMq.MqSendReq mqSendReq : messages) {
            int start = records.position();
            DtMq.MqSendReq message = mqSendReq;
            LogHeader header = new LogHeader();
            assertTrue(header.readAndCheckCrc(new CRC32C(), records));
            assertEquals(LogHeader.TYPE_NORMAL, header.type);
            assertEquals(queueId, header.bizKey);
            assertEquals(message.getMsgHeader().size(), header.bizHeaderLen);
            assertEquals(message.getMsgBody().size(), header.bodyLen);
            assertEquals(LogHeader.computeTotalLen(header.bizHeaderLen, header.bodyLen), header.totalLen);
            assertPayload(records, message.getMsgHeader());
            assertPayload(records, message.getMsgBody());
            assertEquals(start + header.totalLen, records.position());
        }
        assertFalse(records.hasRemaining());
    }

    private static void assertPayload(ByteBuffer buf, ByteString expected) {
        byte[] actual = new byte[expected.size()];
        buf.get(actual);
        assertArrayEquals(expected.toByteArray(), actual);
        if (!expected.isEmpty()) {
            CRC32C crc = new CRC32C();
            crc.update(actual, 0, actual.length);
            assertEquals((int) crc.getValue(), buf.getInt());
        }
    }

    private static final class TrackingBuffers extends Buffers implements AutoCloseable {
        private final SimpleByteBufferPool heap = pool(false);
        private final SimpleByteBufferPool direct = pool(true);
        private final List<RefBuffer> borrowed = new ArrayList<>();

        private static SimpleByteBufferPool pool(boolean direct) {
            return new SimpleByteBufferPool(new SimpleByteBufferPoolConfig(direct, 0,
                    new int[]{MAX_BODY * 2}, new int[]{0}, new int[]{8}));
        }

        @Override
        public RefBuffer borrow(int requestSize, boolean plain, boolean threadSafeRelease) {
            RefBuffer buffer = heap.borrow(plain, requestSize);
            borrowed.add(buffer);
            return buffer;
        }

        @Override
        public RefBuffer borrowDirect(int requestSize) {
            RefBuffer buffer = direct.borrow(false, requestSize);
            borrowed.add(buffer);
            return buffer;
        }

        private void assertAllReleased() {
            for (int i = 0; i < borrowed.size(); i++) {
                assertTrue(borrowed.get(i).isReleased(), "unreleased buffer " + i);
            }
        }

        @Override
        public void close() {
            borrowed.forEach(RefBuffer::clean);
            heap.cleanAll();
            direct.cleanAll();
        }
    }
}
