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
import com.github.dtprj.dongting.common.LongObjMap;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftTimeoutException;
import com.github.dtprj.dongting.raft.impl.RaftCancelException;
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

/** Only the I/O slow path runs in a request fiber. */
public final class MqPull extends DtPriorityQueue.Node<MqPull> {
    private static final DtLog log = DtLogs.getLogger(MqPull.class);

    /**
     * Truncated queues return only a retry cursor. The next cursor is fromSeq + queueCount.
     */
    public static final class QueueResult {
        public final long queueId;
        final long requestedSeq;
        public long fromSeq;
        public int queueCount;
        public boolean truncated;
        // pos of the item at fromSeq, or Long.MAX_VALUE if the seek lands on endSeq
        long resetPos;
        static final byte NONE = 0, BLOCK_MISS = 1, TAIL_MISS = 2;
        // why the memory scan stopped: BLOCK_MISS goes to the idx reader, TAIL_MISS to phase 2a
        byte stopReason;
        // the queue's items occupy [start, start + queueCount) in the flat arrays; phase 2a/2b re-anchor it
        int start;

        private QueueResult(long queueId, long requestedSeq) {
            this.queueId = queueId;
            this.requestedSeq = requestedSeq;
            reset();
        }

        private void reset() {
            fromSeq = requestedSeq;
            queueCount = 0;
            truncated = false;
            resetPos = Long.MAX_VALUE;
            stopReason = NONE;
            start = 0;
        }
    }

    final DtMQ mq;
    final long[] queueIds;
    final long[] fromSeqs;
    private final DtChannel channel;
    final int limit;
    final int bytesLimit;
    private final boolean longPolling;
    private final DtTime deadline;
    final long watchTimeoutNanos;
    private final ReqInfo<MqPullReq> reqInfo;

    // a pending pull continues in a fiber if set, otherwise it waits for new data
    private boolean needFiber;
    boolean done;
    boolean watching;
    boolean ready;
    boolean inFiber;

    // created lazily, one entry per scanned queue; null entry means idle and encodes from fromSeqs
    QueueResult[] results;
    private long[] scannedNextSeqs;

    private boolean cancelled;

    // flat item arrays shared by all queues; msgPositions is allocated lazily, disk items only
    private long[] msgPositions;
    private int[] msgSizes;
    private RefBuffer[] cached;
    // Copies stay unretained during the sync scan: same raft thread, no suspension, so the tail cache cannot
    // evict. Zero-copy refs are retained at add, other refs are pinned before a slow fiber.
    private boolean cachePinned;
    private int count;
    private int bytes;
    private RefBuffer buffer;
    private int responseBodySize;
    private List<ByteBuffer> responseSegments;

    MqPull(DtMQ mq, ReqInfo<MqPullReq> reqInfo) {
        MqPullReq req = reqInfo.reqFrame.getBody();
        this.mq = mq;
        this.reqInfo = reqInfo;
        this.channel = reqInfo.reqContext.getDtChannel();
        this.limit = Math.min(req.limit, mq.serverConfig.maxPullLimit);
        this.bytesLimit = Math.min(req.bytesLimit, mq.serverConfig.maxPullBytesLimit);
        this.deadline = Objects.requireNonNull(reqInfo.reqContext.getTimeout());
        if (req.waitMillis > 0) {
            this.longPolling = true;
            long waitEnd = deadline.createTimeNanos + TimeUnit.MILLISECONDS.toNanos(req.waitMillis);
            this.watchTimeoutNanos = waitEnd - deadline.deadlineNanos <= 0 ? waitEnd : deadline.deadlineNanos;
        } else {
            this.longPolling = false;
            this.watchTimeoutNanos = 0;
        }
        this.queueIds = req.queueIds;
        this.fromSeqs = req.fromSeqs;
    }

    MqPullRespPacket start() {
        try {
            checkCancelled();
            MqPullRespPacket resp = runSync();
            if (resp != null) {
                done = true;
                return resp;
            }
            mq.activePulls.add(this);
            if (needFiber) {
                startFiber();
            } else {
                watch();
            }
            return null;
        } catch (Throwable e) {
            done = true;
            mq.activePulls.remove(this);
            unwatch();
            releaseBuffers();
            throw e;
        }
    }

    void resume() {
        try {
            checkCancelled();
            MqPullRespPacket resp = runSync();
            if (resp != null) {
                complete(resp, null);
            } else if (needFiber) {
                startFiber();
            }
        } catch (Throwable e) {
            complete(null, e);
        }
    }

    private MqPullRespPacket runSync() {
        needFiber = false;
        releaseBuffers();
        cachePinned = false;
        scanMemory();
        return readQueueSync();
    }

    private void startFiber() {
        pinCached();
        inFiber = true;
        new Fiber("mqPull", mq.groupConfig.fiberGroup, new SlowFrame()).start();
    }

    private void pinCached() {
        if (cachePinned) {
            return;
        }
        RefBuffer[] cached = this.cached;
        if (cached != null) {
            int i = 0;
            try {
                for (; i < count; i++) {
                    RefBuffer ref = cached[i];
                    if (ref != null && !zeroCopy(ref, msgSizes[i])) {
                        ref.retain();
                    }
                }
            } catch (Throwable e) {
                for (int j = 0; j < i; j++) {
                    RefBuffer ref = cached[j];
                    if (ref != null && !zeroCopy(ref, msgSizes[j])) {
                        ref.release();
                        cached[j] = null;
                    }
                }
                throw e;
            }
        }
        cachePinned = true;
    }

    private void complete(MqPullRespPacket resp, Throwable ex) {
        if (done) {
            return;
        }
        done = true;
        mq.activePulls.remove(this);
        unwatch();
        if (ex != null) {
            releaseBuffers();
        }
        try {
            MqPullProcessor.completePull(reqInfo, resp, ex);
        } catch (Throwable e) {
            log.error("mq pull completion error", e);
        }
    }

    /** Raft thread only; does not interrupt in-flight I/O or release its buffers prematurely. */
    public void cancel() {
        if (done) {
            return;
        }
        cancelled = true;
        if (!inFiber) {
            complete(null, new RaftCancelException("mq pull cancelled"));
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
            checkCancelled();
            // continue from the memory scan done in runSync()
            return readQueue(0);
        }

        private FrameCallResult rescan(Void unused) {
            releaseBuffers();
            scanMemory();
            return readQueue(0);
        }

        private FrameCallResult restartScan() {
            return Fiber.resume(null, this::rescan);
        }

        private FrameCallResult readQueue(int idx) {
            QueueResult[] results = MqPull.this.results;
            while (results != null && idx < results.length && hasCapacity()) {
                QueueResult r = results[idx];
                if (r != null && r.stopReason == QueueResult.BLOCK_MISS) {
                    // same invariant as the phase 2a guard
                    if (r.queueCount != 0) {
                        BugLog.log("mq pull block miss after collected records: queue={}, fromSeq={}, queueCount={}",
                                r.queueId, r.fromSeq, r.queueCount);
                    } else {
                        snapshotNextSeqs();
                        r.start = count;
                        int next = idx + 1;
                        // a false return means stale state mid-collect: the whole scan restarts
                        return Fiber.call(new MqIdxReader(MqPull.this, mq.manager.queues.get(r.queueId), r),
                                v -> Boolean.TRUE.equals(v) ? readQueue(next) : restartScan());
                    }
                }
                idx++;
            }
            if (!resetPositionsValid()) {
                return restartScan();
            }
            if (count > 0 || hasTruncated()) {
                return prepareResponse();
            }
            if (!longPolling || watchTimeoutNanos - mq.groupConfig.ts.nanoTime <= 0) {
                return prepareResponse();
            }
            if (scannedNextSeqs != null && subscribedQueueChanged()) {
                return restartScan();
            }
            watch();
            return Fiber.frameReturn();
        }

        private boolean subscribedQueueChanged() {
            LongObjMap<MqIdxQueue> queues = mq.manager.queues;
            for (int i = 0; i < queueIds.length; i++) {
                MqIdxQueue queue = queues.get(queueIds[i]);
                long nextSeq = queue == null ? 0 : queue.nextSeq;
                if (nextSeq != scannedNextSeqs[i]) {
                    return true;
                }
            }
            return false;
        }

        private FrameCallResult prepareResponse() {
            int[] offsets = encodeResponse();
            if (offsets == null) {
                complete(finishResponse(), null);
                return Fiber.frameReturn();
            }
            int readCount = 0;
            for (int i = 0; i < count; i++) {
                // Every disk offset follows the header; zero denotes an in-memory record.
                if (offsets[i] != 0) {
                    msgPositions[readCount] = msgPositions[i];
                    msgSizes[readCount] = msgSizes[i];
                    offsets[readCount++] = offsets[i];
                }
            }
            return Fiber.call(mq.raftLog.read(msgPositions, msgSizes, offsets, readCount, buffer.getBuffer(),
                    MqPull.this::isCancelled), this::afterRead);
        }

        private FrameCallResult afterRead(Boolean success) {
            checkCancelled();
            if (!success || !resetPositionsValid()) {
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
        MqIdxManager m = mq.manager;
        // the manager is swapped only inside DtMQ.startInstall(), which sets installing first
        return channelClosed || cancelled || rs.isShouldStop() || rs.installSnapshot || mq.installing
                || m == null || m.markClose;
    }

    void checkCancelled() {
        if (isCancelled()) {
            throw new RaftCancelException("mq pull cancelled");
        }
        if (deadline.isTimeout(mq.raftStatus.ts)) {
            throw new RaftTimeoutException("mq pull timeout");
        }
    }

    private void scanMemory() {
        count = 0;
        bytes = 0;
        scannedNextSeqs = null;
        QueueResult[] results = this.results;
        if (results != null) {
            for (QueueResult r : results) {
                if (r != null) {
                    r.reset();
                }
            }
        }
        LongObjMap<MqIdxQueue> queues = mq.manager.queues;
        for (int i = 0; i < queueIds.length && hasCapacity(); i++) {
            MqIdxQueue queue = queues.get(queueIds[i]);
            if (queue == null || fromSeqs[i] >= queue.nextSeq) {
                continue;
            }
            if (results == null) {
                results = new QueueResult[queueIds.length];
                this.results = results;
            }
            QueueResult r = results[i];
            if (r == null) {
                r = results[i] = new QueueResult(queueIds[i], fromSeqs[i]);
            }
            r.start = count;
            MqIdxReader.scanMemory(this, queue, r);
        }
        // phase 2a: fill the remaining budget with TAIL_MISS queues before any idx reader
        for (int i = 0; results != null && i < results.length && hasCapacity(); i++) {
            QueueResult r = results[i];
            if (r != null && r.stopReason == QueueResult.TAIL_MISS) {
                // hits form a seq suffix: phase 2a/2b only run for queues that collected nothing
                if (r.queueCount != 0) {
                    BugLog.log("mq pull tail miss after collected records: queue={}, fromSeq={}, queueCount={}",
                            r.queueId, r.fromSeq, r.queueCount);
                } else {
                    r.start = count;
                    MqIdxReader.continueScan(this, queues.get(r.queueId), r);
                }
            }
        }
    }

    // nextSeq snapshot taken before a scan can suspend; a later append is detected by the re-check
    private void snapshotNextSeqs() {
        if (scannedNextSeqs != null || !longPolling || count != 0) {
            return;
        }
        long[] snapshot = new long[queueIds.length];
        LongObjMap<MqIdxQueue> queues = mq.manager.queues;
        for (int i = 0; i < queueIds.length; i++) {
            MqIdxQueue queue = queues.get(queueIds[i]);
            snapshot[i] = queue == null ? 0 : queue.nextSeq;
        }
        scannedNextSeqs = snapshot;
    }

    private MqPullRespPacket readQueueSync() {
        QueueResult[] results = this.results;
        for (int i = 0; results != null && i < results.length && hasCapacity(); i++) {
            QueueResult r = results[i];
            if (r != null && r.stopReason == QueueResult.BLOCK_MISS) {
                if (r.queueCount != 0) {
                    BugLog.log("mq pull block miss after collected records: queue={}, fromSeq={}, queueCount={}",
                            r.queueId, r.fromSeq, r.queueCount);
                } else {
                    snapshotNextSeqs();
                    needFiber = true;
                    return null;
                }
            }
        }
        if (count == 0 && !hasTruncated()) {
            if (longPolling && watchTimeoutNanos - mq.groupConfig.ts.nanoTime > 0) {
                return null;
            }
        }
        if (msgPositions != null) {
            for (int i = 0; i < count; i++) {
                if (cached[i] == null) {
                    needFiber = true;
                    return null;
                }
            }
        }
        encodeResponse();
        return finishResponse();
    }

    private boolean hasTruncated() {
        if (results != null) {
            for (QueueResult r : results) {
                if (r != null && r.truncated) {
                    return true;
                }
            }
        }
        return false;
    }

    // soft byte limit: any single item may cross it; collection stops once the total reaches it
    boolean hasCapacity() {
        return count < limit && bytes < bytesLimit;
    }

    private static boolean zeroCopy(RefBuffer ref, int size) {
        return ref != null && size >= RaftServerConfig.GATHERING_WRITE_THRESHOLD;
    }

    void add(long pos, int size, RaftTask task) {
        int count = this.count;
        long[] msgPositions = this.msgPositions;
        int[] msgSizes = this.msgSizes;
        RefBuffer[] cached = this.cached;
        if (msgSizes == null) {
            int n = Math.min(limit, 16);
            msgSizes = new int[n];
            cached = new RefBuffer[n];
            this.msgSizes = msgSizes;
            this.cached = cached;
        } else if (count == msgSizes.length) {
            int n = (int) Math.min(limit, (long) count * 2);
            if (msgPositions != null) {
                msgPositions = Arrays.copyOf(msgPositions, n);
                this.msgPositions = msgPositions;
            }
            msgSizes = Arrays.copyOf(msgSizes, n);
            cached = Arrays.copyOf(cached, n);
            this.msgSizes = msgSizes;
            this.cached = cached;
        }
        if (task != null) {
            RefBuffer ref = Objects.requireNonNull(task.reqData.buffer);
            if (cachePinned || zeroCopy(ref, size)) {
                ref.retain();
            }
            cached[count] = ref;
        } else {
            if (msgPositions == null) {
                msgPositions = new long[msgSizes.length];
                this.msgPositions = msgPositions;
            }
            msgPositions[count] = pos;
            cached[count] = null;
        }
        msgSizes[count] = size;
        this.count = count + 1;
        this.bytes += size;
    }

    private int[] encodeResponse() {
        int count = this.count;
        int bytes = this.bytes;
        QueueResult[] results = this.results;
        int[] msgSizes = this.msgSizes;
        RefBuffer[] cached = this.cached;
        int headerSize = MqPullRespPacket.headerSize(queueIds, fromSeqs, results, bytes);
        int bodySize = headerSize + bytes;
        // zero-copy bytes are excluded from the borrowed response buffer size
        int zeroCopyBytes = 0;
        for (int i = 0; i < count; i++) {
            if (zeroCopy(cached[i], msgSizes[i])) {
                zeroCopyBytes += msgSizes[i];
            }
        }
        int bufferSize = bodySize - zeroCopyBytes;
        RefBuffer buffer = mq.groupConfig.fiberGroup.buffers.borrowDirect(bufferSize);
        this.buffer = buffer;
        ByteBuffer dest = buffer.getBuffer();
        dest.limit(bufferSize);
        MqPullRespPacket.writeHeader(dest, queueIds, fromSeqs, results, bytes);
        ArrayList<ByteBuffer> segs = null;
        int[] offsets = null;
        int segmentStart = 0;
        for (int q = 0; count > 0 && q < results.length; q++) {
            QueueResult r = results[q];
            if (r == null) {
                continue;
            }
            // tail-cache hits form a seq suffix: one contiguous range per queue, emitted in request order
            for (int i = r.start, end = i + r.queueCount; i < end; i++) {
                int size = msgSizes[i];
                RefBuffer ref = cached[i];
                if (ref == null) {
                    if (offsets == null) {
                        offsets = new int[count];
                    }
                    offsets[i] = dest.position();
                    dest.position(dest.position() + size);
                } else {
                    ByteBuffer src = ref.getBuffer();
                    if (zeroCopy(ref, size)) {
                        if (segs == null) {
                            segs = new ArrayList<>(2);
                        }
                        addSegment(dest, segmentStart, segs);
                        segmentStart = dest.position();
                        segs.add(src.duplicate().clear().limit(size));
                    } else {
                        // Apply and replication share the source cursor; leave it unchanged.
                        if (src.hasArray()) {
                            dest.put(src.array(), src.arrayOffset(), size);
                        } else {
                            dest.put(src.duplicate().clear().limit(size));
                        }
                        if (cachePinned) {
                            ref.release();
                        }
                        cached[i] = null;
                    }
                }
            }
        }
        if (segs == null) {
            dest.flip();
        } else {
            addSegment(dest, segmentStart, segs);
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

    private boolean resetPositionsValid() {
        if (results == null) {
            return true;
        }
        long first = -1;
        for (QueueResult r : results) {
            if (r != null && r.truncated) {
                if (first < 0) {
                    first = mq.raftLog.seekFloor();
                }
                if (r.resetPos < first
                        || (r.resetPos == Long.MAX_VALUE && mq.manager.queues.get(r.queueId).nextSeq > r.fromSeq)) {
                    return false;
                }
            }
        }
        return true;
    }

    private MqPullRespPacket finishResponse() {
        MqPullRespPacket result = new MqPullRespPacket(buffer, cached, responseSegments, responseBodySize);
        buffer = null;
        cached = null;
        responseSegments = null;
        return result;
    }

    private void watch() {
        if (!watching) {
            watching = true;
            for (long id : queueIds) {
                HashSet<MqPull> set = mq.waitingPulls.get(id);
                if (set == null) {
                    set = new HashSet<>();
                    mq.waitingPulls.put(id, set);
                }
                set.add(this);
            }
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
        for (long id : queueIds) {
            HashSet<MqPull> set = mq.waitingPulls.get(id);
            set.remove(this);
            if (set.isEmpty()) {
                mq.waitingPulls.remove(id);
            }
        }
    }

    private void releaseBuffers() {
        responseSegments = null;
        if (buffer != null) {
            buffer.release();
            buffer = null;
        }
        RefBuffer[] cached = this.cached;
        if (cached != null) {
            int count = this.count;
            for (int i = 0; i < count; i++) {
                RefBuffer ref = cached[i];
                if (ref != null) {
                    if (cachePinned || zeroCopy(ref, msgSizes[i])) {
                        ref.release();
                    }
                    cached[i] = null;
                }
            }
        }
    }
}
