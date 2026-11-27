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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetPermitException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.NoSuchGroupException;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ReplicaPull {
    private final MqClient client;
    private final RaftClient raftClient;
    private final NioClient nioClient;
    // A removed or replaced group snapshot must not be kept alive by the cache.
    private final Map<GroupInfo, Replica> replicas = Collections.synchronizedMap(new WeakHashMap<>());

    ReplicaPull(MqClient client, RaftClient raftClient) {
        this.client = client;
        this.raftClient = raftClient;
        this.nioClient = raftClient.getNioClient();
    }

    MqPullResp pull(MqPullReq req, DtTime timeout) {
        CompletableFuture<MqPullResp> f = new CompletableFuture<>();
        start(req, timeout, FutureCallback.fromFuture(f));
        try {
            return f.get(timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            DtUtil.restoreInterruptStatus();
            throw new NetException("interrupted", e);
        } catch (TimeoutException e) {
            throw new NetTimeoutException("timeout pulling from group " + req.groupId, e);
        } catch (ExecutionException e) {
            if (DtUtil.rootCause(e) instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            throw new NetException(e);
        }
    }

    void pull(MqPullReq req, DtTime timeout, FutureCallback<MqPullResp> callback) {
        Executor executor = raftClient.getConfig().useBizExecutor ? nioClient.getBizExecutor() : null;
        start(req, timeout, (result, ex) -> {
            if (executor != null) {
                try {
                    executor.execute(() -> complete(callback, result, ex));
                    return;
                } catch (RejectedExecutionException ignored) {
                    // Complete inline if the executor is shutting down.
                }
            }
            complete(callback, result, ex);
        });
    }

    private static void complete(FutureCallback<MqPullResp> callback, MqPullResp result, Throwable ex) {
        if (ex == null) {
            FutureCallback.callSuccess(callback, result);
        } else {
            FutureCallback.callFail(callback, ex);
        }
    }

    private static final class Replica {
        final RaftNode node;
        final DtTime validUntil = new DtTime(15, TimeUnit.SECONDS);

        Replica(RaftNode node) {
            this.node = node;
        }
    }

    private void start(MqPullReq req, DtTime timeout, FutureCallback<MqPullResp> callback) {
        GroupInfo group = raftClient.getGroup(req.groupId);
        if (group == null) {
            callback.call(null, new NoSuchGroupException(req.groupId));
            return;
        }
        Replica replica = replicas.get(group);
        if (replica != null && replica.node.peer.status == PeerStatus.connected && !replica.validUntil.isTimeout()) {
            send(group, replica, req, timeout, callback);
            return;
        }
        ArrayList<RaftNode> nodes = new ArrayList<>(group.servers);
        nodes.sort(Comparator.comparing((RaftNode n) -> n.peer.status != PeerStatus.connected)
                .thenComparing(n -> n == group.leader).thenComparingInt(n -> n.peer.connectRetryCount));
        probe(group, nodes.iterator(), req, timeout, callback);
    }

    private void probe(GroupInfo group, Iterator<RaftNode> nodes, MqPullReq req, DtTime timeout,
                       FutureCallback<MqPullResp> callback) {
        RaftNode node = nodes.next();
        PbIntWritePacket query = new PbIntWritePacket(Commands.RAFT_QUERY_STATUS, req.groupId);
        DtTime probeTimeout = raftClient.createDefaultTimeout();
        if (probeTimeout.compareTo(timeout) > 0) {
            probeTimeout = timeout;
        }
        nioClient.sendRequest(node.peer, query, QueryStatusResp.DECODER, probeTimeout, (packet, ex) -> {
            GroupInfo current = raftClient.getGroup(req.groupId);
            QueryStatusResp s = ex == null ? packet.getBody() : null;
            if (client.getStatus() != MqClient.STATUS_RUNNING) {
                callback.call(null, new NetException("MqClient is not running"));
            } else if (current == null || current.servers != group.servers) {
                callback.call(null, new RaftException("group changed while selecting read replica: " + req.groupId));
            } else if (timeout.isTimeout()) {
                callback.call(null, new NetTimeoutException("timeout selecting read replica for group " + req.groupId));
            } else if (s != null && s.isGroupReady() && s.isReadyForLocalRead()) {
                Replica replica = new Replica(node);
                replicas.put(current, replica);
                send(current, replica, req, timeout, callback);
            } else if (nodes.hasNext() && !(ex instanceof NetPermitException)) {
                probe(group, nodes, req, timeout, callback);
            } else {
                callback.call(null, ex != null ? ex : new RaftException("no readable replica for group " + req.groupId));
            }
        });
    }

    private void send(GroupInfo group, Replica replica, MqPullReq req, DtTime timeout,
                      FutureCallback<MqPullResp> callback) {
        EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTMQ_PULL, req);
        nioClient.sendRequest(replica.node.peer, packet, MqClient.PULL_DECODER, timeout, (result, ex) -> {
            if (ex != null && !(ex instanceof NetPermitException)) {
                replicas.remove(group, replica);
            }
            callback.call(ex == null ? result.getBody() : null, ex);
        });
    }
}
