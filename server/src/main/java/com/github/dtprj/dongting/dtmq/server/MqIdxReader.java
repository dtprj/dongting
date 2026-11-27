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
import com.github.dtprj.dongting.common.Pair;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FrameCall;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.fiber.HandlerFrame;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.impl.TailCache;
import com.github.dtprj.dongting.raft.server.ChecksumException;
import com.github.dtprj.dongting.raft.store.AsyncIoTask;
import com.github.dtprj.dongting.raft.store.LogHeader;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/** Static memory scans serve queues with cached idx blocks; this frame handles missing blocks.
 * Returns false if the scan is stale or the pull has finished. */
final class MqIdxReader extends FiberFrame<Boolean> {
    private final MqPull pull;
    private final MqIdxQueue queue;
    // snapshot of queue.nextSeq: the scan window stays fixed while appends continue
    private final long endSeq;

    // seek search bounds: the first seq with pos >= minPos
    private long low;
    private long high;
    private long minPos;

    // block is null when the current item comes from disk
    private MqIdxBlock block;
    private long seq;
    private long pos;
    private int diskItemSize;

    // one idx block read from disk covers seqs [diskStart, diskEnd)
    private RefBuffer diskBuffer;
    private long diskStartSeq = -1;
    private long diskEndSeq;

    private MqIdxFile readingFile;
    private FiberFuture<Void> pending;

    MqIdxReader(MqPull pull, MqIdxQueue queue) {
        this.pull = pull;
        this.queue = queue;
        this.endSeq = queue.nextSeq;
    }

    // Returns true when no disk index read is needed.
    static boolean scanMemory(MqPull pull, MqIdxQueue queue) {
        MqIdxManager mgr = pull.manager;
        long endSeq = queue.nextSeq;
        long seq = pull.requestedSeq;
        MqIdxBlock block = queue.findBlock(seq);
        if (seq != 0 && block == null) {
            return false;
        }
        if (seq == 0 || mgr.getIdxItemInBlock(block, seq) < pull.mq.raftStatus.firstValidPos) {
            seq = findStartInMemory(pull, queue, endSeq);
            if (seq < 0) {
                return false;
            }
            pull.fromSeq = seq;
            pull.truncated = pull.requestedSeq != 0;
            if (seq == endSeq) {
                return true;
            }
            block = queue.getCachedBlock(seq);
            if (pull.truncated) {
                pull.resetPos = mgr.getIdxItemInBlock(block, seq);
                return true;
            }
        }
        collectMemory(pull, block, seq, endSeq);
        return true;
    }

    // Cached blocks form a contiguous suffix; the whole scan runs without suspension.
    private static void collectMemory(MqPull pull, MqIdxBlock block, long seq, long endSeq) {
        MqIdxManager mgr = pull.manager;
        MqIdxQueue queue = block.owner;
        TailCache tailCache = pull.mq.raftStatus.tailCache;
        while (true) {
            long pos = mgr.getIdxItemInBlock(block, seq);
            long raftIndex = mgr.lastGetRaftIndex;
            RaftTask task = raftIndex == 0 ? null : tailCache.get(raftIndex);
            if (!consumeItem(pull, endSeq, seq, pos, mgr.lastGetSize, task)) {
                return;
            }
            seq++;
            if ((seq & MqIdxBlock.BLOCK_MASK) == 0) {
                block = queue.getCachedBlock(seq);
            }
        }
    }

    /** Same predicate as the seek below: the first seq with pos >= seekFloor. */
    private static long findStartInMemory(MqPull pull, MqIdxQueue queue, long endSeq) {
        MqIdxManager mgr = pull.manager;
        long minPos = pull.mq.raftLog.seekFloor();
        long low = queue.firstAvailableSeq();
        long high = endSeq;
        long seq = low;
        while (low < high) {
            MqIdxBlock block = queue.findBlock(seq);
            if (block == null) {
                return -1;
            }
            long pos = mgr.getIdxItemInBlock(block, seq);
            // a slot with no item is -1, also below minPos
            if (pos < minPos) {
                low = seq + 1;
            } else {
                high = seq;
            }
            seq = low + ((high - low) >>> 1);
        }
        return low;
    }

    private static boolean consumeItem(MqPull pull, long endSeq, long seq, long pos, int size, RaftTask task) {
        if (size < LogHeader.ITEM_HEADER_SIZE) {
            throw new ChecksumException("invalid mq item size: queue=" + pull.queueId + ", seq=" + seq);
        }
        pull.add(pos, size, task);
        return seq + 1 != endSeq && pull.hasCapacity();
    }

    @Override
    public FrameCallResult execute(Void input) {
        seq = pull.requestedSeq;
        if (seq == 0 || seq < queue.firstAvailableSeq()) {
            return seekStart();
        }
        return loadItem(this::afterItem);
    }

    private FrameCallResult seekStart() {
        if (pull.count > 0) {
            return justReturn(false);
        }
        minPos = pull.mq.raftLog.seekFloor();
        low = Math.min(queue.firstAvailableSeq(), endSeq);
        high = endSeq;
        return search();
    }

    private FrameCallResult search() {
        if (low == high) {
            seq = low;
            pull.fromSeq = seq;
            pull.truncated = pull.requestedSeq != 0;
            if (seq == endSeq) {
                return justReturn(true);
            }
            return loadItem(this::afterItem);
        }
        seq = low + ((high - low) >>> 1);
        return loadItem(this::searchStep);
    }

    private FrameCallResult searchStep(Void unused) {
        if (pos < minPos) {
            low = seq + 1;
        } else {
            high = seq;
        }
        return search();
    }

    // Truncated cursors must also remain above seekFloor.
    private FrameCallResult afterItem(Void unused) {
        if (pos < pull.mq.raftStatus.firstValidPos
                || (pull.truncated && pos < pull.mq.raftLog.seekFloor())) {
            return seekStart();
        }
        if (pull.truncated) {
            pull.resetPos = pos;
            return justReturn(true);
        }
        if (block != null) {
            collectMemory(pull, block, seq, endSeq);
            return justReturn(true);
        }
        while (consumeItem(pull, endSeq, seq, pos, diskItemSize, null)) {
            seq++;
            if (seq == diskEndSeq) {
                return loadItem(this::afterItem);
            }
            decodeItem();
        }
        return justReturn(true);
    }

    private FrameCallResult loadItem(FrameCall<Void> next) {
        block = queue.findBlock(seq);
        if (block != null) {
            pos = pull.manager.getIdxItemInBlock(block, seq);
            return Fiber.resume(null, next);
        }
        if (diskStartSeq <= seq && seq < diskEndSeq) {
            decodeItem();
            return Fiber.resume(null, next);
        }
        MqIdxFile file = queue.getLogFile(seq * MqIdxBlock.ITEM_LEN);
        if (file == null || file.isDeleted()) {
            pos = -1;
            diskItemSize = 0;
            return Fiber.resume(null, next);
        }
        diskStartSeq = seq & ~((long) MqIdxBlock.BLOCK_MASK);
        diskEndSeq = Math.min(diskStartSeq + MqIdxBlock.BLOCK_ITEMS, endSeq);
        if (diskBuffer == null) {
            diskBuffer = pull.mq.groupConfig.fiberGroup.buffers.borrowDirectLocal(
                    MqIdxBlock.DISK_BLOCK_BYTES);
        }
        ByteBuffer buf = diskBuffer.getBuffer();
        buf.clear().limit((int) (diskEndSeq - diskStartSeq) * MqIdxBlock.ITEM_LEN);
        file.incReaders();
        readingFile = file;
        long offset = diskStartSeq * MqIdxBlock.ITEM_LEN & (queue.getFileSize() - 1);
        pending = new AsyncIoTask(pull.mq.groupConfig.fiberGroup, file).read(buf, offset);
        return pending.await(v -> {
            endRead();
            if (!pull.tryContinue()) {
                return justReturn(false);
            }
            decodeItem();
            return Fiber.resume(null, next);
        });
    }

    private void decodeItem() {
        ByteBuffer buf = diskBuffer.getBuffer();
        int offset = (int) (seq - diskStartSeq) * MqIdxBlock.ITEM_LEN;
        pos = buf.getLong(offset);
        long timestamp = buf.getLong(offset + 8);
        diskItemSize = buf.getInt(offset + 24);
        int actualCrc = buf.getInt(offset + 28);
        // no item: a pre-allocated file that was never written
        if (pos == 0 && timestamp == 0 && diskItemSize == 0 && actualCrc == 0) {
            pos = -1;
            return;
        }
        CRC32C crc = new CRC32C();
        RaftUtil.updateCrc(crc, buf, offset, MqIdxBlock.ITEM_LEN - 4);
        if (actualCrc != (int) crc.getValue()) {
            throw new ChecksumException("mq idx crc check failed: queue=" + queue.queueId + ", seq=" + seq);
        }
        // a flushed hole has all-zero fields and a valid crc
        if (diskItemSize == 0) {
            pos = -1;
        }
    }

    private void endRead() {
        if (readingFile != null) {
            readingFile.decReaders();
            readingFile = null;
        }
    }

    @Override
    protected FrameCallResult doFinally() {
        return awaitPending(null);
    }

    private FrameCallResult awaitPending(Pair<Void, Throwable> unused) {
        if (pending != null && !pending.isDone()) {
            return Fiber.call(new HandlerFrame<>(new SimpleFrame<>("waitMqIdxRead",
                    f -> pending.await(f::justReturn))), this::awaitPending);
        }
        endRead();
        if (diskBuffer != null) {
            diskBuffer.release();
            diskBuffer = null;
        }
        return Fiber.frameReturn();
    }
}
