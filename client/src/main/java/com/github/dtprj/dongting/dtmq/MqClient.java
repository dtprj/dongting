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
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.dtmq.codec.MqPullRespCallback;
import com.github.dtprj.dongting.dtmq.codec.MqSendReq;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftClientConfig;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.codec.DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR;

/**
 * Client for sending and pulling dtmq messages. Register nodes and groups through {@link #getRaftClient()}.
 * Async calls may wait for outbound capacity. Callback dispatch follows {@link RaftClientConfig#useBizExecutor}.
 */
public class MqClient extends AbstractLifeCircle {
    private static final DecoderCallbackCreator<MqPullResp> PULL_DECODER =
            ctx -> ctx.toDecoderCallback(new MqPullRespCallback());

    private final MqClientConfig config;
    private final RaftClient raftClient;
    private final boolean ownRaftClient;

    /** Create a client with its own transport and default settings. */
    public MqClient() {
        this(new MqClientConfig(), new RaftClientConfig(), new NioClientConfig("MqClient"));
    }

    /** Create a client that starts and stops its own RaftClient. */
    public MqClient(MqClientConfig config, RaftClientConfig raftConfig, NioClientConfig nioConfig) {
        this(config, new RaftClient(raftConfig, nioConfig), true);
    }

    /** For internal sharing with KvClient. Stopping this client does not cancel requests submitted to {@link RaftClient}. */
    public MqClient(MqClientConfig config, RaftClient raftClient) {
        this(config, raftClient, false);
    }

    private MqClient(MqClientConfig config, RaftClient raftClient, boolean ownRaftClient) {
        this.config = Objects.requireNonNull(config);
        this.raftClient = Objects.requireNonNull(raftClient);
        this.ownRaftClient = ownRaftClient;
    }

    /** Returns the RaftClient used for routing and connections. */
    public RaftClient getRaftClient() {
        return raftClient;
    }

    @Override
    protected void doStart() {
        if (ownRaftClient) {
            raftClient.start();
        } else if (raftClient.getStatus() != STATUS_RUNNING) {
            throw new IllegalStateException("the shared RaftClient should be started before MqClient");
        }
    }

    @Override
    protected void doStop(DtTime timeout, boolean force) {
        if (ownRaftClient) {
            raftClient.stop(timeout);
        }
    }

    private void checkRunning() {
        if (status != STATUS_RUNNING) {
            throw new IllegalStateException("MqClient is not running");
        }
    }

    /**
     * Append a message through the leader and wait for acknowledgement. The queue ID must be positive;
     * the header is optional and the body must be non-empty. The server assigns the timestamp and
     * sequence number; neither is written back to the supplied message. The client retries at most
     * once, only when the server rejected the request before append. A failed send may still commit.
     *
     * <p>Do not modify the header or body arrays during the call. They can be reused as soon as
     * this method returns or throws, even on timeout or interruption.
     */
    public void send(int groupId, DtMsg message) {
        EncodableBodyWritePacket packet = sendPacket(groupId, message);
        raftClient.sendRequest(groupId, packet, VOID_DECODE_CALLBACK_CREATOR, raftClient.createDefaultTimeout());
    }

    /**
     * Asynchronous variant of {@link #send(int, DtMsg)}. Do not modify the header or body arrays
     * until the callback is invoked. They can be reused in the callback, even on failure.
     */
    public void send(int groupId, DtMsg message, FutureCallback<Void> callback) {
        Objects.requireNonNull(callback, "callback");
        EncodableBodyWritePacket packet = sendPacket(groupId, message);
        raftClient.sendRequest(groupId, packet, VOID_DECODE_CALLBACK_CREATOR, raftClient.createDefaultTimeout(),
                (result, ex) -> callback.call(null, ex));
    }

    private EncodableBodyWritePacket sendPacket(int groupId, DtMsg message) {
        checkRunning();
        DtUtil.checkPositive(groupId, "groupId");
        DtUtil.checkPositive(message.queueId, "queueId");
        if (message.header != null && message.header.length > config.maxHeaderSize) {
            throw new IllegalArgumentException("message header exceeds maxHeaderSize: " + config.maxHeaderSize);
        }
        if (message.body == null || message.body.length == 0) {
            throw new IllegalArgumentException("message body must not be null or empty");
        }
        if (message.body.length > config.maxBodySize) {
            throw new IllegalArgumentException("message body exceeds maxBodySize: " + config.maxBodySize);
        }
        return new EncodableBodyWritePacket(Commands.DTMQ_SEND, new MqSendReq(groupId, message));
    }

    /**
     * Read consecutive messages from a queue. Returned messages own their byte arrays and need no release.
     * On Java 11 and later, a CRC32C mismatch fails the whole pull. Java 8 skips CRC32C checks.
     *
     * @param groupId positive raft group ID
     * @param queueId positive queue ID
     * @param fromSeq first sequence number to read (inclusive), or zero for the earliest available
     * @param limit maximum number of messages, positive
     * @param bytesLimit positive soft limit on raw log bytes; the last record can exceed it
     * @param waitMillis how long the server may wait for data; zero polls immediately
     * @return a possibly empty batch; continue at {@code fromSeq + count} from the returned batch.
     *         If {@code truncated} is true, the requested position expired: no records are returned
     *         and the call returns immediately; the returned {@code fromSeq} is the earliest seq still
     *         available. Retry from it.
     */
    public MqPullResp pull(Integer groupId, long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis) {
        MqPullReq req = pullReq(groupId, queueId, fromSeq, limit, bytesLimit, waitMillis);
        DtTime timeout = pullTimeout(waitMillis);
        if (req.leaderOnly) {
            EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTMQ_PULL, req);
            return raftClient.sendRequest(groupId, packet, PULL_DECODER, timeout).getBody();
        }
        return raftClient.sendReplicaReadRequest(groupId, Commands.DTMQ_PULL, req, PULL_DECODER, timeout);
    }

    /** Asynchronous variant of {@link #pull(Integer, long, long, int, int, long)}. */
    public void pull(Integer groupId, long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis,
                     FutureCallback<MqPullResp> callback) {
        Objects.requireNonNull(callback, "callback");
        MqPullReq req = pullReq(groupId, queueId, fromSeq, limit, bytesLimit, waitMillis);
        DtTime timeout = pullTimeout(waitMillis);
        if (req.leaderOnly) {
            EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTMQ_PULL, req);
            raftClient.sendRequest(groupId, packet, PULL_DECODER, timeout,
                    (result, ex) -> callback.call(ex == null ? result.getBody() : null, ex));
        } else {
            raftClient.sendReplicaReadRequest(groupId, Commands.DTMQ_PULL, req, PULL_DECODER, timeout, callback);
        }
    }

    private MqPullReq pullReq(int groupId, long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis) {
        checkRunning();
        DtUtil.checkPositive(groupId, "groupId");
        DtUtil.checkPositive(queueId, "queueId");
        DtUtil.checkNotNegative(fromSeq, "fromSeq");
        DtUtil.checkPositive(limit, "limit");
        DtUtil.checkPositive(bytesLimit, "bytesLimit");
        DtUtil.checkNotNegative(waitMillis, "waitMillis");
        MqPullReq req = new MqPullReq(groupId, queueId, fromSeq, limit, bytesLimit, waitMillis);
        req.leaderOnly = config.leaderOnly;
        return req;
    }

    private DtTime pullTimeout(long waitMillis) {
        long rpcMillis = raftClient.getConfig().rpcTimeoutMillis;
        long total = waitMillis > Long.MAX_VALUE - rpcMillis ? Long.MAX_VALUE : waitMillis + rpcMillis;
        return new DtTime(total, TimeUnit.MILLISECONDS);
    }
}
