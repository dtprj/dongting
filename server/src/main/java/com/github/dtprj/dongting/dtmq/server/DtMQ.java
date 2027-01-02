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

import com.github.dtprj.dongting.codec.DecodeContext;
import com.github.dtprj.dongting.codec.DecoderCallback;
import com.github.dtprj.dongting.codec.ParseUtil;
import com.github.dtprj.dongting.common.DtBugException;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.LongObjMap;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberCondition;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.NioConfig;
import com.github.dtprj.dongting.net.NioNet;
import com.github.dtprj.dongting.raft.impl.FileUtil;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.server.RaftGroup;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftInput;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.server.ReqInfo;
import com.github.dtprj.dongting.raft.sm.Snapshot;
import com.github.dtprj.dongting.raft.sm.SnapshotInfo;
import com.github.dtprj.dongting.raft.sm.StateMachine;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.raft.store.RaftLog;
import com.github.dtprj.dongting.servutil.DtPriorityQueue;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
public class DtMQ implements StateMachine {

    private static final DtLog log = DtLogs.getLogger(DtMQ.class);

    private static final String MQ_IDX_DIR = "mqIdx";

    final RaftGroupConfigEx groupConfig;
    final MqServerConfig serverConfig;
    final RaftStatusImpl raftStatus;

    private File mqIdxDir;

    MqIdxManager manager;
    RaftLog raftLog;
    final HashSet<MqPull> activePulls = new HashSet<>();
    final LongObjMap<HashSet<MqPull>> waitingPulls = new LongObjMap<>();
    final DtPriorityQueue<MqPull> waitingPullsByWatchDeadline = new DtPriorityQueue<>();
    final ArrayDeque<MqPull> readyPulls = new ArrayDeque<>();
    final FiberCondition pullCondition;

    boolean installing;

    private RaftGroup raftGroup;

    public DtMQ(RaftGroupConfigEx groupConfig, MqServerConfig serverConfig) {
        DtUtil.checkPositive(serverConfig.maxHeaderSize, "maxHeaderSize");
        DtUtil.checkPositive(serverConfig.maxBodySize, "maxBodySize");
        if (serverConfig.maxPullLimit <= 0 || serverConfig.maxPullLimit > ParseUtil.MAX_COLLECTION_SIZE) {
            throw new IllegalArgumentException("maxPullLimit: " + serverConfig.maxPullLimit
                    + " (expected: 1.." + ParseUtil.MAX_COLLECTION_SIZE + ")");
        }
        DtUtil.checkPositive(serverConfig.maxPullBytesLimit, "maxPullBytesLimit");
        DtUtil.checkPositive(serverConfig.maxWaitMillis, "maxWaitMillis");
        this.groupConfig = groupConfig;
        this.serverConfig = serverConfig;
        this.raftStatus = (RaftStatusImpl) groupConfig.raftStatus;
        this.pullCondition = groupConfig.fiberGroup.newCondition("mqPull");
        // mq deletes raft logs by time, so snapshots are kept while the logs exist
        groupConfig.maxKeepSnapshots = 0;
        groupConfig.installOldestSnapshot = true;
    }

    @Override
    public void setRaftGroup(RaftGroup raftGroup) {
        this.raftGroup = raftGroup;
        this.raftLog = ((RaftGroupImpl) raftGroup).groupComponents.raftLog;
    }

    @Override
    public void checkNioConfig(NioConfig nioConfig) {
        long maxItem = (long) serverConfig.maxHeaderSize + serverConfig.maxBodySize;
        long max = nioConfig.maxBodySize - NioNet.SIZE_DELTA;
        if (maxItem > max) {
            throw new IllegalArgumentException("maxHeaderSize plus maxBodySize is too large: "
                    + maxItem + ", group=" + groupConfig.groupId);
        }
        long total = maxItem + serverConfig.maxPullBytesLimit; // soft limit
        if (total > max) {
            throw new IllegalArgumentException("maxPullBytesLimit is too large: total=" + total
                    + ", group=" + groupConfig.groupId);
        }
    }

    @Override
    public void onChannelDisconnected(DtChannel channel) {
    }

    /** Raft thread only; arguments must be validated by the caller.
     * Returns a synchronous data response, or null if the pull handles completion itself. */
    public MqPullRespPacket pull(ReqInfo<MqPullReq> reqInfo) {
        return new MqPull(this, reqInfo).start();
    }

    /** Raft thread only; individual requests can also be cancelled through MqPull.cancel(). */
    public void cancelPendingPulls() {
        MqPull[] pulls = activePulls.toArray(new MqPull[0]);
        for (MqPull pull : pulls) {
            pull.cancel();
        }
        pullCondition.signalAll();
    }

    private void afterAppend(long queueId) {
        HashSet<MqPull> pulls = waitingPulls.get(queueId);
        if (pulls != null) {
            for (MqPull pull : pulls) {
                pull.signal();
            }
        }
    }

    private final class PullWatchFrame extends FiberFrame<Void> {
        PullWatchFrame() {
            super("mqPullWatch");
        }

        @Override
        public FrameCallResult execute(Void input) {
            if (isGroupShouldStopPlain()) {
                cancelPendingPulls();
                return Fiber.frameReturn();
            }
            long now = groupConfig.ts.nanoTime;
            while (!waitingPullsByWatchDeadline.isEmpty() && waitingPullsByWatchDeadline.peekPriority() - now <= 0) {
                //noinspection DataFlowIssue
                MqPull pull = waitingPullsByWatchDeadline.poll().element;
                if (!pull.done && pull.watching && !pull.inFiber && !pull.ready) {
                    pull.ready = true;
                    readyPulls.addLast(pull);
                }
            }
            for (int i = 0; i < 64; i++) {
                MqPull pull = readyPulls.pollFirst();
                if (pull == null) {
                    break;
                }
                pull.ready = false;
                if (!pull.done && pull.watching && !pull.inFiber) {
                    pull.resume();
                }
            }
            if (!readyPulls.isEmpty()) {
                return Fiber.yield(this);
            }
            if (waitingPullsByWatchDeadline.isEmpty()) {
                return pullCondition.await(groupConfig.fiberGroup.shouldStopCondition, this);
            }
            long rest = waitingPullsByWatchDeadline.peekPriority() - groupConfig.ts.nanoTime;
            if (rest <= 0) {
                return Fiber.yield(this);
            }
            return pullCondition.await(rest, TimeUnit.NANOSECONDS,
                    groupConfig.fiberGroup.shouldStopCondition, this);
        }
    }

    @Override
    public DecoderCallback<?> createHeaderCallback(int bizType, DecodeContext context) {
        return null;
    }

    @Override
    public DecoderCallback<?> createBodyCallback(int bizType, DecodeContext context) {
        return null;
    }

    @Override
    public FiberFuture<Object> exec(RaftInput input) {
        RaftReqData reqData = input.reqData;
        if (reqData.type != LogHeader.TYPE_NORMAL) {
            return FiberFuture.completedFuture(groupConfig.fiberGroup, null);
        }
        if (installing) {
            throw new DtBugException("dtmq exec during install snapshot");
        }
        RaftTask rt = (RaftTask) input;
        @SuppressWarnings("unchecked")
        FiberFuture<Object> f = (FiberFuture<Object>) (FiberFuture<?>) manager.appendAsync(
                reqData.bizKey, rt.raftLogPosition, reqData.timestamp, reqData.totalLen, reqData.index);
        long queueId = reqData.bizKey;
        if (f.isDone()) {
            if (f.getEx() == null) {
                afterAppend(queueId);
            }
        } else {
            f.registerCallback((v, ex) -> {
                if (ex == null) {
                    afterAppend(queueId);
                }
            });
        }
        return f;
    }

    @Override
    public FiberFuture<Snapshot> takeSnapshot(SnapshotInfo snapshotInfo) {
        MqSnapshot s = new MqSnapshot(snapshotInfo, manager.queues, groupConfig.fiberGroup);
        FiberFuture<Snapshot> f = groupConfig.fiberGroup.newFuture("dtmqSnapshot");
        manager.flusher.flushAll().registerCallback((v, ex) -> {
            if (ex != null) {
                s.close();
                f.completeExceptionally(ex);
            } else {
                f.complete(s);
            }
        });
        return f;
    }

    @Override
    public FiberFuture<Void> startInstall(boolean clean) {
        installing = true;
        cancelPendingPulls();
        FiberFuture<Void> f;
        if (clean) {
            f = manager.destroyAllBeforeInstallSnapshot();
        } else {
            f = manager.close();
        }
        return f.convert("dtmqStartInstall", v -> {
            manager = new MqIdxManager(groupConfig, serverConfig, mqIdxDir);
            return null;
        });
    }

    @Override
    public FiberFuture<Void> installSnapshot(long lastIncludeIndex, int lastIncludeTerm, long offset,
                                             boolean done, ByteBuffer data) {
        if (!installing) {
            throw new DtBugException("mq installSnapshot before startInstall");
        }
        if (data != null) {
            try {
                MqSnapshot.parseChunk(data, manager);
            } catch (Exception e) {
                // return via future so the snapshot buffer callback still releases the buffer
                return FiberFuture.failedFuture(groupConfig.fiberGroup, e);
            }
        }
        if (done) {
            manager.start();
            installing = false;
            log.info("dtmq install/recover done, queues={}, groupId={}",
                    manager.queues.size(), groupConfig.groupId);
        }
        return FiberFuture.completedFuture(groupConfig.fiberGroup, null);
    }

    @Override
    public FiberFuture<Void> start() {
        mqIdxDir = new File(groupConfig.dataDir, MQ_IDX_DIR);
        FiberFuture<Void> ready = groupConfig.fiberGroup.newFuture("initMqIdxDir");
        groupConfig.blockIoExecutor.execute(() -> {
            try {
                if (mqIdxDir.isDirectory()) {
                    // Persist all existing queue directory entries in one operation.
                    FileUtil.forceDir(mqIdxDir);
                } else {
                    FileUtil.ensureDir(mqIdxDir);
                }
                ready.fireComplete(null);
            } catch (Throwable e) {
                ready.fireCompleteExceptionally(e);
            }
        });
        return ready.convert("startMq", v -> {
            RaftUtil.checkStop(groupConfig.fiberGroup);
            startFibers();
            return null;
        });
    }

    private void startFibers() {
        manager = new MqIdxManager(groupConfig, serverConfig, mqIdxDir);
        manager.start();
        new Fiber("mqPullWatch" + groupConfig.groupId, groupConfig.fiberGroup,
                new PullWatchFrame()).setDaemon(true).start();
        String fiberName = "mqMarkDelete" + groupConfig.groupId;
        Fiber f = new Fiber(fiberName, groupConfig.fiberGroup,
                new SimpleFrame<>(fiberName, frame -> {
            if (raftStatus.isInitFinished() && !raftStatus.installSnapshot) {
                long bound = groupConfig.ts.wallClockMillis - serverConfig.logRetentionSeconds * 1000L;
                raftGroup.markTruncateByTimestamp(bound,
                        groupConfig.autoDeleteLogDelaySeconds * 1000L);
            }
            return Fiber.sleep(groupConfig.autoDeleteLogMarkIntervalSeconds * 1000L, frame);
        }));
        f.setDaemon(true).start();
    }

    @Override
    public FiberFuture<Void> stop() {
        cancelPendingPulls();
        MqIdxManager m = manager;
        if (m == null) {
            return FiberFuture.completedFuture(groupConfig.fiberGroup, null);
        }
        return m.close();
    }
}
