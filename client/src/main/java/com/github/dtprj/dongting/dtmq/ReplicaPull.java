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
import com.github.dtprj.dongting.raft.GroupInfo;
import com.github.dtprj.dongting.raft.GroupInfoManagerImpl;
import com.github.dtprj.dongting.raft.NoSuchGroupException;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftNode;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ReplicaPull {
    private final MqClient client;
    private final RaftClient raftClient;
    private final GroupInfoManagerImpl groupInfoManager;
    private final NioClient nioClient;

    ReplicaPull(MqClient client, RaftClient raftClient) {
        this.client = client;
        this.raftClient = raftClient;
        this.groupInfoManager = (GroupInfoManagerImpl) raftClient.getGroupInfoManager();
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
            if (e.getCause() instanceof NetTimeoutException) {
                throw (NetTimeoutException) e.getCause();
            }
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
        RaftNode cached = groupInfoManager.getCachedReadServer(group);
        if (cached != null) {
            send(group, cached, req, timeout, callback, false);
            return;
        }
        select(group, req, timeout, callback);
    }

    private void select(GroupInfo group, MqPullReq req, DtTime timeout, FutureCallback<MqPullResp> callback) {
        groupInfoManager.fetchReadServer(group, timeout).whenComplete((selected, ex) -> {
            if (client.getStatus() != MqClient.STATUS_RUNNING) {
                callback.call(null, new NetException("MqClient is not running"));
            } else if (timeout.isTimeout()) {
                callback.call(null, new NetTimeoutException("timeout selecting read replica for group " + req.groupId));
            } else if (ex != null) {
                callback.call(null, ex);
            } else {
                GroupInfo current = groupInfoManager.getGroup(req.groupId);
                if (current == null || !current.sameRegistration(selected)) {
                    callback.call(null, new NoSuchGroupException(req.groupId));
                } else if (!current.sameMembership(selected) && !current.contains(selected.readServer)) {
                    select(current, req, timeout, callback);
                } else {
                    send(current, selected.readServer, req, timeout, callback, true);
                }
            }
        });
    }

    private void send(GroupInfo group, RaftNode node, MqPullReq req, DtTime timeout,
                      FutureCallback<MqPullResp> callback, boolean afterLookup) {
        EncodableBodyWritePacket packet = new EncodableBodyWritePacket(Commands.DTMQ_PULL, req);
        packet.acquirePermitNoWait = afterLookup;
        nioClient.sendRequest(node.peer, packet, MqClient.PULL_DECODER, timeout, (result, ex) -> {
            MqPullResp resp = ex == null ? result.getBody() : null;
            if (resp != null && resp.readyForLocalRead) {
                groupInfoManager.refreshReadServer(group, node);
            } else if (ex == null || RaftClient.shouldMarkServerFailed(ex, afterLookup)) {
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
