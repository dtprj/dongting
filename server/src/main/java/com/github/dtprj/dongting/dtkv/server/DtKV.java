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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.DtBugException;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.Pair;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvReq;
import com.github.dtprj.dongting.dtkv.KvResult;
import com.github.dtprj.dongting.dtkv.WatchNotifyReq;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NioConfig;
import com.github.dtprj.dongting.net.NioNet;
import com.github.dtprj.dongting.net.NioServer;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.server.RaftCallback;
import com.github.dtprj.dongting.raft.server.RaftGroup;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftInput;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.sm.Snapshot;
import com.github.dtprj.dongting.raft.sm.SnapshotInfo;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.LogHeader;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * @author huangli
 */
public class DtKV implements StateMachine {

    private static final DtLog log = DtLogs.getLogger(DtKV.class);

    private static final long LOG_DELETE_CHECK_MILLIS = 60_000;

    // since we not implements raft log-read, all read biz type of read operation are reserved and not used
    public static final int BIZ_TYPE_PUT = 0;
    // public static final int BIZ_TYPE_GET = 1;
    public static final int BIZ_TYPE_REMOVE = 2;
    public static final int BIZ_TYPE_MKDIR = 3;
    // public static final int BIZ_TYPE_LIST = 4;
    // public static final int BIZ_TYPE_BATCH_GET = 5;
    public static final int BIZ_TYPE_BATCH_PUT = 6;
    public static final int BIZ_TYPE_BATCH_REMOVE = 7;
    public static final int BIZ_TYPE_CAS = 8;
    // Watch operations may update the state machine, but not persist to raft log, treat as read-only.
    // After leadership transfer, the client should re-execute the watch operation (idempotent) to new leader.
    // public static final int BIZ_TYPE_WATCH = 9;
    // public static final int BIZ_TYPE_UNWATCH = 10;
    public static final int BIZ_TYPE_PUT_TEMP_NODE = 11;
    public static final int BIZ_MK_TEMP_DIR = 12;
    public static final int BIZ_TYPE_EXPIRE = 13; // no expire command in Commands class, since it's launched by raft leader
    public static final int BIZ_TYPE_UPDATE_TTL = 14;
    public static final int BIZ_TYPE_TRY_LOCK = 15;
    public static final int BIZ_TYPE_UNLOCK = 16;
    public static final int BIZ_TYPE_RENEW_LOCK = 17;

    public final Timestamp ts;
    final DtKVExecutor dtkvExecutor;

    private final FiberGroup mainFiberGroup;
    private final RaftGroupConfigEx config;
    public final KvServerConfig kvConfig;
    final boolean useSeparateExecutor;

    volatile KvStatus kvStatus;
    private EncodeStatus encodeStatus;
    private long installOffset;
    private volatile boolean stopped;

    final ServerWatchManager watchManager;
    final TtlManager ttlManager;

    private RaftGroupImpl raftGroup;

    public DtKV(RaftGroupConfigEx config, KvServerConfig kvConfig) {
        this.mainFiberGroup = config.fiberGroup;
        this.config = config;
        this.useSeparateExecutor = kvConfig.useSeparateExecutor;
        this.kvConfig = kvConfig;
        if (useSeparateExecutor) {
            this.ts = new Timestamp();
        } else {
            this.ts = config.ts;
        }
        this.dtkvExecutor = new DtKVExecutor(config.groupId, ts, useSeparateExecutor ? null : mainFiberGroup);
        watchManager = new ServerWatchManager(config.groupId, ts, kvConfig) {
            @Override
            protected void sendRequest(ChannelInfo ci, WatchNotifyReq req, ArrayList<ChannelWatch> watchList,
                                       int requestEpoch, boolean fireNext) {
                EncodableBodyWritePacket p = new EncodableBodyWritePacket(Commands.DTKV_WATCH_NOTIFY_PUSH, req);
                DtTime timeout = new DtTime(5, TimeUnit.SECONDS);
                DecoderCallbackCreator<WatchNotifyRespCallback> decoder =
                        ctx -> ctx.toDecoderCallback(new WatchNotifyRespCallback(req.notifyList.size()));
                RpcCallback<WatchNotifyRespCallback> c = (result, ex) -> {
                    Runnable r = () -> watchManager.processNotifyResult(
                            ci, watchList, result, ex, requestEpoch, fireNext);
                    // ignore submit failure (stopped)
                    DtKV.this.dtkvExecutor.submitTaskInAnyThread(r);
                };
                ((NioServer) ci.channel.getOwner()).sendRequest(ci.channel, p, decoder, timeout, c);
            }
        };
        this.ttlManager = new TtlManager(ts, this::expire);
        KvImpl kvImpl = new KvImpl(watchManager, ttlManager, ts, config.groupId, kvConfig);
        updateStatus(false, kvImpl);
    }

    @Override
    public void setRaftGroup(RaftGroup raftGroup) {
        this.raftGroup = (RaftGroupImpl) raftGroup;
        watchManager.selfNodeId = DtUtil.checkPositive(
                this.raftGroup.groupComponents.serverConfig.nodeId, "nodeId");
    }

    @Override
    public void checkNioConfig(NioConfig nioConfig) {
        // x2 for cas operation
        long min = (long) KvClientConfig.MAX_VALUE_SIZE * 2 + KvClientConfig.MAX_KEY_SIZE;
        if (nioConfig.maxBodySize < min + NioNet.SIZE_DELTA) {
            throw new IllegalArgumentException("maxBodySize too small: " + nioConfig.maxBodySize
                    + ", group=" + config.groupId);
        }
    }

    @Override
    public void onChannelDisconnected(DtChannel channel) {
        // ignore submit failure (stopped)
        dtkvExecutor.submitTaskInAnyThread(() -> {
            try {
                watchManager.removeByChannel(channel);
            } catch (Throwable e) {
                log.error("remove watches failed. groupId={}, remote={}", config.groupId,
                        channel.getRemoteAddr(), e);
            }
        });
    }

    @Override
    public DecoderCallback<Object> createHeaderCallback(int bizType, DecodeContext context) {
        return null;
    }

    @Override
    public DecoderCallback<KvReq> createBodyCallback(int bizType, DecodeContext context) {
        return context.toDecoderCallback(new KvReq.KvReqCallback());
    }

    @Override
    public FiberFuture<Object> exec(RaftInput input) {
        RaftTask rt = (RaftTask) input;
        long leaderCreateTimeMillis = rt.reqData.timestamp;
        long localCreateNanos = rt.localCreateNanos;
        long index = rt.reqData.index;
        FiberFuture<Object> f = mainFiberGroup.newFuture("dtkv-exec");
        if (useSeparateExecutor) {
            // assert submit success
            dtkvExecutor.submitTaskInFiberThread(() -> {
                try {
                    Object r = exec0(index, leaderCreateTimeMillis, localCreateNanos, input);
                    f.fireComplete(r);
                } catch (Exception e) {
                    f.fireCompleteExceptionally(e);
                }
            });
        } else {
            try {
                Object r = exec0(index, leaderCreateTimeMillis, localCreateNanos, input);
                f.complete(r);
            } catch (Exception e) {
                f.completeExceptionally(e);
            }
        }
        return f;
    }

    private Object exec0(long index, long leaderCreateTimeMillis, long localCreateNanos, RaftInput input) {
        if (kvStatus.installSnapshot) {
            throw new DtBugException("dtkv is install snapshot");
        }
        KvReq req = (KvReq) input.bizBody;
        KvImpl kv = kvStatus.kvImpl;
        int bizType = input.reqData.bizType;
        boolean useTtl = bizType == BIZ_TYPE_PUT_TEMP_NODE || bizType == BIZ_MK_TEMP_DIR
                || bizType == BIZ_TYPE_UPDATE_TTL || bizType == BIZ_TYPE_TRY_LOCK;
        kv.opContext.init(bizType, req.ownerUuid, useTtl ? req.ttlMillis : 0, leaderCreateTimeMillis, localCreateNanos);
        ByteArray key = req.key == null ? null : new ByteArray(req.key);
        switch (bizType) {
            case BIZ_TYPE_PUT:
            case BIZ_TYPE_PUT_TEMP_NODE:
                // two commands has different op context, so the result is different
                return kv.put(index, key, req.value);
            case BIZ_TYPE_REMOVE:
                return kv.remove(index, key);
            case BIZ_TYPE_MKDIR:
            case BIZ_MK_TEMP_DIR:
                // two commands has different op context, so the result is different
                return kv.mkdir(index, key);
            case BIZ_TYPE_BATCH_PUT:
                return kv.batchPut(index, req.keys, req.values);
            case BIZ_TYPE_BATCH_REMOVE:
                return kv.batchRemove(index, req.keys);
            case BIZ_TYPE_CAS:
                return kv.compareAndSet(index, key, req.expectValue, req.value);
            case BIZ_TYPE_EXPIRE:
                long expectRaftIndex = req.ttlMillis; // yes!
                return kv.expire(index, key, expectRaftIndex);
            case BIZ_TYPE_UPDATE_TTL:
                return kv.updateTtl(index, key);
            case BIZ_TYPE_RENEW_LOCK:
                return kv.renewLock(index, key, KvImpl.readLockVersion(req.value));
            case BIZ_TYPE_TRY_LOCK:
                return kv.tryLock(index, key, req.value);
            case BIZ_TYPE_UNLOCK:
                return kv.unlock(index, key, KvImpl.readLockVersion(req.value));
            default:
                throw new IllegalArgumentException("unknown bizType " + bizType);
        }
    }

    /**
     * raft lease read, can read in any threads.
     * <p>
     * For simplification, this method reads the latest snapshot, rather than the one specified by
     * the raftIndex parameter, and this does not violate linearizability.
     *
     * @see com.github.dtprj.dongting.raft.server.RaftGroup#leaseRestMillis(Timestamp, com.github.dtprj.dongting.raft.impl.RaftShareStatus)
     */
    public KvResult get(ByteArray key) {
        KvStatus kvStatus = this.kvStatus;
        if (kvStatus.installSnapshot) {
            return new KvResult(KvCodes.INSTALL_SNAPSHOT);
        }
        return kvStatus.kvImpl.get(key);
    }

    /**
     * raft lease read, can read in any threads.
     * <p>
     * For simplification, this method reads the latest snapshot, rather than the one specified by
     * the raftIndex parameter, and this does not violate linearizability.
     *
     * @see com.github.dtprj.dongting.raft.server.RaftGroup#leaseRestMillis(Timestamp, com.github.dtprj.dongting.raft.impl.RaftShareStatus)
     */
    public Pair<Integer, List<KvResult>> batchGet(List<byte[]> keys) {
        KvStatus kvStatus = this.kvStatus;
        if (kvStatus.installSnapshot) {
            return new Pair<>(KvCodes.INSTALL_SNAPSHOT, null);
        }
        return kvStatus.kvImpl.batchGet(keys);
    }

    /**
     * raft lease read, can read in any threads.
     * <p>
     * For simplification, this method reads the latest snapshot, rather than the one specified by
     * the raftIndex parameter, and this does not violate linearizability.
     *
     * @see com.github.dtprj.dongting.raft.server.RaftGroup#leaseRestMillis(Timestamp, com.github.dtprj.dongting.raft.impl.RaftShareStatus)
     */
    public Pair<Integer, List<KvResult>> list(ByteArray key, long limit) {
        KvStatus kvStatus = this.kvStatus;
        if (kvStatus.installSnapshot) {
            return new Pair<>(KvCodes.INSTALL_SNAPSHOT, null);
        }
        return kvStatus.kvImpl.list(key, limit);
    }

    @Override
    public FiberFuture<Void> startInstall(boolean clean) {
        return submitInstall(() -> {
            watchManager.reset();
            ttlManager.reset();
            updateStatus(true, new KvImpl(watchManager, ttlManager, ts, config.groupId, kvConfig));
            encodeStatus = new EncodeStatus();
            installOffset = 0;
        });
    }

    @Override
    public FiberFuture<Void> installSnapshot(long lastIncludeIndex, int lastIncludeTerm, long offset,
                                             boolean done, ByteBuffer data) {
        return submitInstall(() -> install0(offset, done, data));
    }

    private FiberFuture<Void> submitInstall(Runnable task) {
        FiberFuture<Void> f = mainFiberGroup.newFuture("dtkv-install-snapshot");
        dtkvExecutor.submitTaskInFiberThread(f, () -> {
            try {
                task.run();
                f.fireComplete(null);
            } catch (Exception ex) {
                // Only a new startInstall may resume after a failed chunk.
                encodeStatus = null;
                f.fireCompleteExceptionally(ex);
            }
        });
        return f;
    }

    private void install0(long offset, boolean done, ByteBuffer data) {
        if (encodeStatus == null) {
            throw new RaftException("no active dtkv snapshot install");
        }
        if (offset != installOffset) {
            throw new RaftException("snapshot offset mismatch: expected=" + installOffset + ", actual=" + offset);
        }
        KvImpl kvImpl = kvStatus.kvImpl;
        if (data != null) {
            installOffset += data.remaining();
            while (data.hasRemaining() && encodeStatus.readFromBuffer(data)) {
                kvImpl.installSnapshotPut(encodeStatus);
                encodeStatus.reset();
            }
        }
        if (done) {
            // Even an empty store has a root record.
            if (installOffset == 0 || !encodeStatus.isAtRecordBoundary()) {
                throw new RaftException("incomplete dtkv snapshot at offset " + installOffset);
            }
            updateStatus(false, kvImpl);
            encodeStatus = null;
        }
    }

    @Override
    public FiberFuture<Snapshot> takeSnapshot(SnapshotInfo si) {
        if (kvStatus.installSnapshot) {
            throw new RaftException("dtkv is install snapshot");
        }
        KvStatus currentKvStatus = kvStatus;
        int currentEpoch = currentKvStatus.epoch;
        Supplier<Boolean> cancel = () -> kvStatus.epoch != currentEpoch;
        FiberFuture<Snapshot> f = mainFiberGroup.newFuture("take-snapshot-" + config.groupId);
        dtkvExecutor.submitTaskInFiberThread(f, () -> {
            try {
                log.info("take snapshot. lastIncludedIndex={}, lastIncludedTerm={}", si.lastIncludedIndex, si.lastIncludedTerm);
                KvSnapshot s = new KvSnapshot(config.groupId, si, currentKvStatus.kvImpl, cancel, dtkvExecutor);
                f.fireComplete(s);
            } catch (Exception ex) {
                f.fireCompleteExceptionally(ex);
            }
        });
        return f;
    }

    @Override
    public FiberFuture<Void> start() {
        dtkvExecutor.start();
        // ignore submit failure (stopped)
        dtkvExecutor.startDaemonTask("watch-dispatch", new DtKVExecutor.DtKVExecutorTask() {
            final long defaultDelayNanos = kvConfig.watchDispatchIntervalMillis * 1_000_000L;

            @Override
            protected long execute() {
                return dispatchWatchTask() ? defaultDelayNanos : 0;
            }

            @Override
            protected boolean shouldPause() {
                return kvStatus.installSnapshot;
            }

            @Override
            protected boolean shouldStop() {
                return stopped || config.raftServer.getStatus() > AbstractLifeCircle.STATUS_RUNNING;
            }

            @Override
            protected long defaultDelayNanos() {
                return defaultDelayNanos;
            }
        });

        // ignore submit failure (stopped)
        dtkvExecutor.startDaemonTask("expireTask" + config.groupId, ttlManager.task);

        ((RaftStatusImpl) config.raftStatus).roleChangeListener = (oldRole, newRole) -> {
            // ignore submit failure (stopped)
            dtkvExecutor.submitTaskInFiberThread(() -> ttlManager.roleChange(newRole));
        };

        String fiberName = "kvMarkDelete" + config.groupId;
        Fiber markDeleteFiber = new Fiber(fiberName, mainFiberGroup, new SimpleFrame<>(fiberName, frame -> {
            RaftStatusImpl rs = (RaftStatusImpl) config.raftStatus;
            if (!rs.installSnapshot && rs.reservedSnapshotIndex > 0) {
                raftGroup.markTruncateByIndex(rs.reservedSnapshotIndex,
                        config.autoDeleteLogDelaySeconds * 1000L);
            }
            return Fiber.sleep(LOG_DELETE_CHECK_MILLIS, frame);
        }));
        markDeleteFiber.setDaemon(true).start();
        return FiberFuture.completedFuture(mainFiberGroup, null);
    }

    private boolean dispatchWatchTask() {
        if (kvStatus.installSnapshot) {
            return true;
        }
        boolean b = watchManager.dispatch();
        watchManager.cleanTimeoutChannel(kvConfig.watchTimeoutMillis * 1_000_000L);
        return b;
    }

    @Override
    public void onGroupStop() {
        // called in raft thread, dispatch to the thread that owns watch data
        // ignore submit failure (executor stopped, no watches to notify)
        dtkvExecutor.submitTaskInAnyThread(watchManager::pushGroupStopEvent);
    }

    @Override
    public FiberFuture<Void> stop() {
        if (!stopped) {
            stopped = true;
            // assert submit result is true
            dtkvExecutor.submitTaskInFiberThread(() -> ttlManager.stop = true);
            dtkvExecutor.stop();
        }
        return FiberFuture.completedFuture(mainFiberGroup, null);
    }

    private synchronized void updateStatus(boolean installSnapshot, KvImpl kvImpl) {
        if (kvStatus == null) {
            kvStatus = new KvStatus(installSnapshot, kvImpl, 0);
        } else {
            kvStatus = new KvStatus(installSnapshot, kvImpl, kvStatus.epoch + 1);
        }
    }

    private void expire(TtlInfo ttlInfo) {
        // expire operation should execute in state machine after write quorum is reached,
        // this is, submit as a raft task.
        KvReq req = new KvReq();
        req.key = ttlInfo.key.getData();
        req.ttlMillis = ttlInfo.raftIndex;
        RaftCallback callback = new RaftCallback() {
            @Override
            public void success(long raftIndex, Object result) {
                // notify new lock owner if any
                if (result instanceof KvImpl.KvResultWithNewOwnerInfo) {
                    KvServerUtil.notifyNewLockOwner(raftGroup, (KvImpl.KvResultWithNewOwnerInfo) result);
                }

                // to remove from pendingQueue:
                // if KvCodes.SUCCESS, removed in KvImpl.doRemoveInLock
                // if KvCodes.NOT_FOUND, no need to remove, already removed
                // if KvCodes.TTL_INDEX_MISMATCH, removed when updateTtl() called (or KvImpl.doRemoveInLock)
            }

            @Override
            public void fail(Throwable ex) {
                // ignore submit failure (group stopped)
                dtkvExecutor.submitTaskInAnyThread(() -> ttlManager.retry(ttlInfo, ex));
            }
        };
        RaftReqData reqData = RaftReqData.build(LogHeader.TYPE_NORMAL, DtKV.BIZ_TYPE_EXPIRE, req);
        RaftTask ri = new RaftTask(reqData, null, req,
                null, false, callback);
        // no flow control here
        raftGroup.groupComponents.linearTaskRunner.submitRaftTaskInBizThread(ri);
    }

}
