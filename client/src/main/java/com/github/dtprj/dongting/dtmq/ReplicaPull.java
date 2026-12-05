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
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PeerStatus;
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.GroupInfoManager;
import com.github.dtprj.dongting.raft.NoSuchGroupException;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftNode;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ReplicaPull {
    private final MqClient client;
    private final RaftClient raftClient;
    private final GroupInfoManager groupInfoManager;
    private final NioClient nioClient;

    ReplicaPull(MqClient client, RaftClient raftClient) {
        this.client = client;
        this.raftClient = raftClient;
        this.groupInfoManager = raftClient.getGroupInfoManager();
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

    private void start(MqPullReq req, DtTime timeout, FutureCallback<MqPullResp> callback) {
        GroupInfo group = groupInfoManager.getGroup(req.groupId);
        if (group == null) {
            callback.call(null, new NoSuchGroupException(req.groupId));
            return;
        }
        RaftNode cached = group.readServer;
        long age = System.currentTimeMillis() - group.readServerRefreshMillis;
        if (cached != null && cached.peer.status == PeerStatus.connected
                && age >= 0 && age < GroupInfo.READ_SERVER_TTL_MILLIS) {
            send(group, cached, req, timeout, callback, false);
            return;
        }
        CompletableFuture<RaftNode> lookup = groupInfoManager.findReadServer(group, n -> {
            if (timeout.isTimeout()) {
                return DtUtil.failedFuture(new TimeoutException("pull deadline expired before status query"));
            }
            DtTime rpcTimeout = raftClient.createDefaultTimeout();
            return raftClient.queryRaftServerStatus(n, req.groupId,
                    rpcTimeout.compareTo(timeout) < 0 ? rpcTimeout : timeout);
        });
        // Connecting candidates can outlast the pull deadline.
        ScheduledFuture<?> timer = DtUtil.SCHEDULED_SERVICE.schedule(
                () -> raftClient.executeInBizExecutor(() -> lookup.complete(null)),
                timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
        lookup.whenComplete((node, ex) -> {
            timer.cancel(false);
            GroupInfo current = groupInfoManager.getGroup(req.groupId);
            if (client.getStatus() != MqClient.STATUS_RUNNING) {
                callback.call(null, new NetException("MqClient is not running"));
            } else if (current == null || current.servers != group.servers) {
                callback.call(null, new RaftException("group changed while selecting read replica: " + req.groupId));
            } else if (timeout.isTimeout()) {
                callback.call(null, new NetTimeoutException("timeout selecting read replica for group " + req.groupId));
            } else if (ex != null) {
                callback.call(null, ex);
            } else if (node == null) {
                callback.call(null, new RaftException("no readable replica for group " + req.groupId));
            } else {
                send(group, node, req, timeout, callback, true);
            }
        });
    }

    private void send(GroupInfo group, RaftNode node, MqPullReq req, DtTime timeout,
                      FutureCallback<MqPullResp> callback, boolean noWait) {
        EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTMQ_PULL, req);
        packet.acquirePermitNoWait = noWait;
        nioClient.sendRequest(node.peer, packet, MqClient.PULL_DECODER, timeout, (result, ex) -> {
            MqPullResp resp = ex == null ? result.getBody() : null;
            if (resp != null && resp.readyForLocalRead) {
                groupInfoManager.refreshReadServer(req.groupId, node);
            } else if (!RaftClient.isClientRpcError(ex)) {
                // Updating GroupInfo takes the raft lock; complete the pull after invalidation, off the I/O thread.
                raftClient.executeInBizExecutor(() -> {
                    groupInfoManager.markReadServerFailed(group, node);
                    callback.call(resp, ex);
                });
                return;
            }
            callback.call(resp, ex);
        });
    }
}
