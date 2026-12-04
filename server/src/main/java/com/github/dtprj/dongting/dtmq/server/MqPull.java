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

import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.raft.server.ReqInfo;
import com.github.dtprj.dongting.servutil.DtPriorityQueue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Only the I/O slow path runs in a request fiber.
 */
public final class MqPull extends DtPriorityQueue.Node<MqPull> {
    private static final DtLog log = DtLogs.getLogger(MqPull.class);

    final DtMQ mq;
    // bound at creation: install replaces mq.manager, and a pull must never mix two managers
    final MqIdxManager manager;
    final long queueId;
    final long requestedSeq;
    long fromSeq;
    boolean truncated;
    // pos of the item at fromSeq, or Long.MAX_VALUE if the seek lands on endSeq
    long resetPos;
    private final DtChannel channel;
    final int limit;
    final int bytesLimit;
    private final boolean longPolling;
    private final DtTime deadline;
    final long watchTimeoutNanos;
    private final ReqInfo<MqPullReq> reqInfo;

    boolean done;
    boolean watching;
    boolean ready;
    boolean inFiber;

    // the starting index could not be resolved from cache, so nothing is collected yet
    private boolean needsIdxRead;
    // nextSeq when the scan started, to detect appends during disk reads
    private long scannedNextSeq;

    private boolean cancelled;

    private long[] diskPositions;
    private int[] diskSizes;
    private RefBuffer[] cached;
    // Non-null entries below pinnedEnd are retained; the rest are borrowed from the tail cache.
    private int pinnedEnd;
    int count;
    private int bytes;
    private int zeroCopyBytes;
    private RefBuffer buffer;
    private int responseBodySize;
    private List<ByteBuffer> responseSegments;

    MqPull(DtMQ mq, ReqInfo<MqPullReq> reqInfo) {
        MqPullReq req = reqInfo.reqFrame.getBody();
        this.mq = mq;
        this.manager = Objects.requireNonNull(mq.manager);
        this.reqInfo = reqInfo;
        this.channel = reqInfo.reqContext.getDtChannel();
        this.limit = Math.min(req.limit, mq.serverConfig.maxPullLimit);
        this.bytesLimit = Math.min(req.bytesLimit, mq.serverConfig.maxPullBytesLimit);
        this.deadline = Objects.requireNonNull(reqInfo.reqContext.getTimeout());
        if (req.waitMillis > 0) {
            this.longPolling = true;
            long waitMillis = Math.min(req.waitMillis, mq.serverConfig.maxWaitMillis);
            this.watchTimeoutNanos = deadline.createTimeNanos + TimeUnit.MILLISECONDS.toNanos(waitMillis);
        } else {
            this.longPolling = false;
            this.watchTimeoutNanos = 0;
        }
        this.queueId = req.queueId;
        this.requestedSeq = req.fromSeq;
    }

    MqPullRespPacket start() {
        try {
            MqPullRespPacket resp = poll(true);
            if (resp != null) {
                done = true;
            }
            return resp;
        } catch (Throwable e) {
            finish();
            throw e;
        }
    }

    void resume() {
        try {
            MqPullRespPacket resp = poll(false);
            if (resp != null) {
                complete(resp, null);
            }
        } catch (Throwable e) {
            complete(null, e);
        }
    }

    private MqPullRespPacket poll(boolean firstPoll) {
        if (!tryContinue()) {
            return null;
        }
        scanMemory();
        boolean needsDisk = needsIdxRead || (count > 0 && cached[0] == null);
        if (!needsDisk && !shouldWaitForData()) {
            encodeResponse();
            return finishResponse();
        }
        if (firstPoll) {
            mq.activePulls.add(this);
        }
        if (needsDisk) {
            startFiber();
        } else if (firstPoll) {
            watch();
        }
        return null;
    }

    private void startFiber() {
        pinCached();
        inFiber = true;
        new Fiber("mqPull", mq.groupConfig.fiberGroup, new SlowFrame()).start();
    }

    private void pinCached() {
        int count = this.count;
        RefBuffer[] cached = this.cached;
        int pinnedEnd = this.pinnedEnd;
        try {
            for (; pinnedEnd < count; pinnedEnd++) {
                RefBuffer ref = cached[pinnedEnd];
                if (ref != null) {
                    ref.retain();
                }
            }
        } finally {
            this.pinnedEnd = pinnedEnd;
        }
    }

    private void complete(WritePacket resp, Throwable ex) {
        if (done) {
            return;
        }
        finish();
        try {
            MqPullProcessor.completePull(reqInfo, resp, ex);
        } catch (Throwable e) {
            log.error("mq pull completion error", e);
        }
    }

    // a finished response owns its buffers, so releaseBuffers() here only acts on abandoned pulls
    private void finish() {
        done = true;
        mq.activePulls.remove(this);
        unwatch();
        releaseBuffers();
    }

    /**
     * Raft thread only; does not interrupt in-flight I/O or release its buffers prematurely.
     */
    public void cancel() {
        if (done) {
            return;
        }
        cancelled = true;
        if (!inFiber) {
            finishCancelled();
        }
    }

    private void finishCancelled() {
        if (channel != null && !channel.getChannel().isOpen()) {
            finish();
        } else {
            complete(MqPullProcessor.createCancelledResp(), null);
        }
    }

    void signal() {
        if (done || inFiber || ready) {
            return;
        }
        ready = true;
        mq.readyPulls.addLast(this);
        mq.pullCondition.signalAll();
    }

    private final class SlowFrame extends FiberFrame<Void> {
        @Override
        public FrameCallResult execute(Void input) {
            if (getFiber().isDaemon()) {
                throw new RaftException("mq pull should not run in daemon fiber");
            }
            if (!tryContinue()) {
                return Fiber.frameReturn();
            }
            // continue from the memory scan done in poll()
            return readQueue();
        }

        private FrameCallResult rescan(Void unused) {
            releaseBuffers();
            scanMemory();
            return readQueue();
        }

        // the scan is stale: drop its result and scan again from memory
        private FrameCallResult restartScan() {
            return Fiber.resume(null, this::rescan);
        }

        private FrameCallResult readQueue() {
            if (needsIdxRead) {
                // needsIdxRead implies the queue exists, and queues are never removed from a manager
                return Fiber.call(new MqIdxReader(MqPull.this, manager.queues.get(queueId)), this::afterIdxRead);
            }
            return afterIdxRead(true);
        }

        private FrameCallResult afterIdxRead(Boolean success) {
            if (!tryContinue()) {
                return Fiber.frameReturn();
            }
            if (!success || resetPositionInvalid()) {
                return restartScan();
            }
            if (!shouldWaitForData()) {
                return prepareResponse();
            }
            // appends during the disk read can't signal a pull that is not watching yet
            if (currentNextSeq() != scannedNextSeq) {
                return restartScan();
            }
            watch();
            return Fiber.frameReturn();
        }

        private FrameCallResult prepareResponse() {
            int[] offsets = encodeResponse();
            if (offsets == null) {
                complete(finishResponse(), null);
                return Fiber.frameReturn();
            }
            return Fiber.call(mq.raftLog.read(diskPositions, diskSizes, offsets, offsets.length, buffer.getBuffer(),
                    MqPull.this::isCancelled), this::afterRead);
        }

        private FrameCallResult afterRead(Boolean success) {
            if (!tryContinue()) {
                return Fiber.frameReturn();
            }
            if (!success || resetPositionInvalid()) {
                return restartScan();
            }
            complete(finishResponse(), null);
            return Fiber.frameReturn();
        }

        @Override
        protected FrameCallResult handle(Throwable ex) {
            complete(null, ex);
            return Fiber.frameReturn();
        }

        @Override
        protected FrameCallResult doFinally() {
            inFiber = false;
            return Fiber.frameReturn();
        }
    }

    private boolean isCancelled() {
        RaftGroupConfigEx gc = mq.groupConfig;
        boolean channelClosed = channel != null && !channel.getChannel().isOpen();
        if (Thread.currentThread() != gc.fiberGroup.thread) {
            return channelClosed || gc.fiberGroup.shareStatusSource.getShareStatus(true).shouldStop;
        }
        RaftStatusImpl rs = mq.raftStatus;
        return channelClosed || cancelled || rs.isShouldStop() || rs.installSnapshot || manager != mq.manager
                || manager.markClose;
    }

    // Raft thread, only before or after I/O; false means the pull is finished (expired silently, or cancelled)
    boolean tryContinue() {
        if (done) {
            return false;
        }
        if (deadline.isTimeout(mq.raftStatus.ts)) {
            if (log.isDebugEnabled()) {
                long waitedMillis = TimeUnit.NANOSECONDS.toMillis(
                        mq.raftStatus.ts.nanoTime - deadline.createTimeNanos);
                log.debug("mq pull expired, drop without response: groupId={}, queueId={}, fromSeq={}, "
                                + "timeout={}ms, waited={}ms", mq.groupConfig.groupId, queueId, requestedSeq,
                        deadline.getTimeout(TimeUnit.MILLISECONDS), waitedMillis);
            }
            finish();
            return false;
        }
        if (isCancelled()) {
            finishCancelled();
            return false;
        }
        return true;
    }

    private void scanMemory() {
        fromSeq = requestedSeq;
        count = 0;
        bytes = 0;
        zeroCopyBytes = 0;
        truncated = false;
        resetPos = Long.MAX_VALUE;
        MqIdxQueue queue = manager.queues.get(queueId);
        scannedNextSeq = queue == null ? 0 : queue.nextSeq;
        needsIdxRead = queue != null && requestedSeq < scannedNextSeq && !MqIdxReader.scanMemory(this, queue);
    }

    // nextSeq of the queue, 0 when it is absent or empty
    private long currentNextSeq() {
        MqIdxQueue queue = manager.queues.get(queueId);
        return queue == null ? 0 : queue.nextSeq;
    }

    private boolean shouldWaitForData() {
        return count == 0 && !truncated && longPolling
                && watchTimeoutNanos - mq.groupConfig.ts.nanoTime > 0;
    }

    // soft byte limit: any single item may cross it; collection stops once the total reaches it
    boolean hasCapacity() {
        return count < limit && bytes < bytesLimit;
    }

    private static boolean zeroCopy(int size) {
        return size >= RaftServerConfig.GATHERING_WRITE_THRESHOLD;
    }

    void add(long pos, int size, RaftTask task) {
        int count = this.count;
        RefBuffer[] cached = this.cached;
        if (cached == null) {
            cached = new RefBuffer[Math.min(limit, 16)];
            this.cached = cached;
        } else if (count == cached.length) {
            cached = Arrays.copyOf(cached, (int) Math.min(limit, (long) count * 2));
            this.cached = cached;
        }
        if (task != null) {
            cached[count] = Objects.requireNonNull(task.reqData.buffer);
            if (zeroCopy(size)) {
                zeroCopyBytes += size;
            }
        } else {
            if (diskSizes == null) {
                diskSizes = new int[cached.length];
                diskPositions = new long[cached.length];
            } else if (count == diskSizes.length) {
                diskSizes = Arrays.copyOf(diskSizes, cached.length);
                diskPositions = Arrays.copyOf(diskPositions, cached.length);
            }
            diskPositions[count] = pos;
            diskSizes[count] = size;
            cached[count] = null;
        }
        this.count = count + 1;
        this.bytes += size;
    }

    private int[] encodeResponse() {
        int count = this.count;
        int bytes = this.bytes;
        RefBuffer[] cached = this.cached;
        long maxSeq = currentNextSeq() - 1;
        boolean readyForLocalRead = mq.raftStatus.isReadyForLocalRead();
        int headerSize = MqPullRespPacket.headerSize(queueId, fromSeq, count, truncated, maxSeq, readyForLocalRead, bytes);
        int bodySize = headerSize + bytes;
        // A single queue's FIFO caches leave all disk records before the first cache hit.
        int diskCount = 0;
        while (diskCount < count && cached[diskCount] == null) {
            diskCount++;
        }
        int bufferSize = bodySize - zeroCopyBytes;
        RefBuffer buffer = mq.groupConfig.fiberGroup.buffers.borrowDirect(bufferSize);
        this.buffer = buffer;
        ByteBuffer dest = buffer.getBuffer();
        dest.limit(bufferSize);
        MqPullRespPacket.writeHeader(dest, queueId, fromSeq, count, truncated, maxSeq, readyForLocalRead, bytes);
        ArrayList<ByteBuffer> segs = null;
        int[] offsets = diskCount == 0 ? null : new int[diskCount];
        for (int i = 0; i < diskCount; i++) {
            offsets[i] = dest.position();
            dest.position(dest.position() + diskSizes[i]);
        }
        int segmentStart = 0;
        for (int i = diskCount; i < count; i++) {
            RefBuffer ref = cached[i];
            ByteBuffer src = ref.getBuffer();
            int size = src.remaining();
            // Replication and log write share the source cursor; leave it unchanged.
            if (zeroCopy(size)) {
                if (segs == null) {
                    segs = new ArrayList<>(2);
                }
                addSegment(dest, segmentStart, segs);
                segmentStart = dest.position();
                segs.add(src.slice());
            } else {
                if (src.hasArray()) {
                    dest.put(src.array(), src.arrayOffset() + src.position(), size);
                } else {
                    dest.put(src.duplicate());
                }
                if (i < pinnedEnd) {
                    ref.release();
                }
                cached[i] = null;
            }
        }
        if (segs == null) {
            dest.flip();
        } else {
            addSegment(dest, segmentStart, segs);
            pinCached();
        }
        responseBodySize = bodySize;
        responseSegments = segs;
        return offsets;
    }

    private void addSegment(ByteBuffer dest, int start, ArrayList<ByteBuffer> segs) {
        if (dest.position() > start) {
            ByteBuffer view = dest.duplicate();
            view.flip().position(start);
            segs.add(view);
        }
    }

    private boolean resetPositionInvalid() {
        return truncated && (resetPos < mq.raftLog.seekFloor()
                || (resetPos == Long.MAX_VALUE && currentNextSeq() > fromSeq));
    }

    private MqPullRespPacket finishResponse() {
        MqPullRespPacket result = new MqPullRespPacket(buffer, cached, responseSegments, responseBodySize);
        buffer = null;
        cached = null;
        pinnedEnd = 0;
        responseSegments = null;
        return result;
    }

    private void watch() {
        if (!watching) {
            watching = true;
            HashSet<MqPull> set = mq.waitingPulls.get(queueId);
            if (set == null) {
                set = new HashSet<>();
                mq.waitingPulls.put(queueId, set);
            }
            set.add(this);
        }
        if (!mq.waitingPullsByWatchDeadline.contains(this)) {
            mq.waitingPullsByWatchDeadline.add(this, watchTimeoutNanos);
            if (mq.waitingPullsByWatchDeadline.peek() == this) {
                mq.pullCondition.signalAll();
            }
        }
    }

    private void unwatch() {
        if (!watching) {
            return;
        }
        watching = false;
        mq.waitingPullsByWatchDeadline.remove(this);
        HashSet<MqPull> set = mq.waitingPulls.get(queueId);
        set.remove(this);
        if (set.isEmpty()) {
            mq.waitingPulls.remove(queueId);
        }
    }

    private void releaseBuffers() {
        responseSegments = null;
        if (buffer != null) {
            buffer.release();
            buffer = null;
        }
        for (int i = 0; i < pinnedEnd; i++) {
            RefBuffer ref = cached[i];
            if (ref != null) {
                ref.release();
            }
        }
        cached = null;
        pinnedEnd = 0;
    }
}
