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

import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.IndexedQueue;
import com.github.dtprj.dongting.common.LongObjMap;
import com.github.dtprj.dongting.common.MutableBool;
import com.github.dtprj.dongting.common.MutableInt;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FutureFrame;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.server.ChecksumException;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.store.FileQueue;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.zip.CRC32C;

/**
 * Mq idx storage of a raft group, keyed by queueId: the queue map, the global block FIFO
 * and eviction. Flushing is driven by {@link MqIdxFlusher}. Not thread-safe.
 *
 * @author huangli
 */
class MqIdxManager {

    private static final DtLog log = DtLogs.getLogger(MqIdxManager.class);

    final RaftGroupConfigEx groupConfig;
    final MqServerConfig serverConfig;
    final File dir;
    final MqIdxFlusher flusher;

    final LongObjMap<MqIdxQueue> queues = new LongObjMap<>();

    private final int maxCachedBlocks;

    private final IndexedQueue<MqIdxBlock> fifo;

    // appends over the block limit share this one pending future until evict() or close() releases it
    private FiberFuture<Void> blockFuture;

    private final FiberFuture<Void> cachedNullFuture;

    long lastGetTimestamp;
    int lastGetSize;
    long lastGetRaftIndex;

    boolean markClose;

    private FiberFuture<Void> closeFuture;

    MqIdxManager(RaftGroupConfigEx groupConfig, MqServerConfig serverConfig, File dir) {
        this.groupConfig = groupConfig;
        this.serverConfig = serverConfig;
        this.dir = dir;
        DtUtil.checkPositive(serverConfig.mqIdxItemsPerFile, "mqIdxItemsPerFile");
        if (serverConfig.mqIdxItemsPerFile % MqIdxBlock.BLOCK_ITEMS != 0) {
            // flushes write whole blocks, so file boundaries must align to block boundaries
            throw new IllegalArgumentException("mqIdxItemsPerFile must be a multiple of "
                    + MqIdxBlock.BLOCK_ITEMS + ": " + serverConfig.mqIdxItemsPerFile);
        }
        if (Integer.bitCount(serverConfig.mqIdxItemsPerFile) != 1) {
            throw new IllegalArgumentException("mqIdxItemsPerFile must be power of 2: "
                    + serverConfig.mqIdxItemsPerFile);
        }
        if (serverConfig.mqIdxFlushBatchItems < MqIdxBlock.BLOCK_ITEMS) {
            // a batch starts at the block-aligned writeFinishSeq+1, so a smaller cap
            // could not advance past a mid-block writeFinishSeq
            throw new IllegalArgumentException("mqIdxFlushBatchItems must be at least "
                    + MqIdxBlock.BLOCK_ITEMS + ": " + serverConfig.mqIdxFlushBatchItems);
        }
        DtUtil.checkPositive(serverConfig.mqIdxFlushIntervalMillis, "mqIdxFlushIntervalMillis");
        DtUtil.checkPositive(serverConfig.mqIdxFlushAllConcurrency, "mqIdxFlushAllConcurrency");
        DtUtil.checkPositive(serverConfig.mqIdxFlushThreshold, "mqIdxFlushThreshold");
        DtUtil.checkPositive(serverConfig.mqIdxCacheBlocks, "mqIdxCacheBlocks");
        this.maxCachedBlocks = serverConfig.mqIdxCacheBlocks;
        this.fifo = new IndexedQueue<>(maxCachedBlocks);
        this.flusher = new MqIdxFlusher(this);
        this.cachedNullFuture = FiberFuture.completedFuture(groupConfig.fiberGroup, null);
    }

    void start() {
        flusher.start();
    }

    /**
     * Registers a queue from a snapshot. No block is loaded here: the queue is not dirty
     * (its data below nextSeq is durable by the save-snapshot ordering), and the block
     * covering the nextSeq window is loaded lazily on the first append.
     * <p>
     * Only called on a fresh manager: install closes the old manager and rebuilds it
     * before re-registering, so a queue entry is never replaced in place.
     */
    void register(long queueId, long nextSeq) {
        MqIdxQueue q = new MqIdxQueue(this, queueId, nextSeq);
        q.init();
        queues.put(queueId, q);
    }

    FiberFuture<Void> appendAsync(long queueId, long pos, long timestamp, int itemSize, long raftIndex) {
        MqIdxQueue q = queues.get(queueId);
        if (q == null) {
            // absent from the snapshot: a brand-new queue starting at block-aligned seq 0, so
            // there is no head block to load; replay regenerates all of its items from the log
            q = new MqIdxQueue(this, queueId, 0);
            q.init();
            queues.put(queueId, q);
        }
        FiberFuture<Void> loadFuture = q.ensureHeadLoaded();
        if (loadFuture == null) {
            q.append(q.nextSeq, pos, timestamp, itemSize, raftIndex);
            if (fifo.size() > maxCachedBlocks && !markClose) {
                if (blockFuture == null) {
                    blockFuture = groupConfig.fiberGroup.newFuture("mqIdxFlowControl");
                    log.warn("mq idx cache full, flow control engaged: groupId={}, cachedBlocks={}, limit={}",
                            groupConfig.groupId, fifo.size(), maxCachedBlocks);
                    flusher.flushAll();
                }
                return blockFuture;
            }
            return cachedNullFuture;
        }
        // the load path skips flow control: precise control would need a pending queue, approximate is enough
        return loadFuture.convert("mqIdxAppend", v -> {
            MqIdxQueue q2 = queues.get(queueId);
            q2.append(q2.nextSeq, pos, timestamp, itemSize, raftIndex);
            return null;
        });
    }

    private void completeBlockFuture() {
        FiberFuture<Void> f = blockFuture;
        if (f != null) {
            blockFuture = null;
            f.fireComplete(null);
        }
    }

    void onSeal(MqIdxBlock b) {
        fifo.addLast(b);
        evict();
    }

    /**
     * Returns the position, or -1 if the item is not in memory or the slot is empty;
     * lastGetTimestamp/lastGetSize/lastGetRaftIndex are updated when the block is in memory.
     */
    long getIdxItemInCache(long queueId, long seq) {
        MqIdxQueue q = queues.get(queueId);
        MqIdxBlock b = q == null ? null : q.findBlock(seq);
        if (b == null) {
            return -1;
        }
        return getIdxItemInBlock(b, seq);
    }

    /**
     * Returns the position, or -1 if the slot holds no item (size is 0); timestamp, size and
     * raftIndex are exposed via the lastGet fields.
     */
    long getIdxItemInBlock(MqIdxBlock b, long seq) {
        ByteBuffer buffer = b.buffer;
        int slot = ((int) (seq & MqIdxBlock.BLOCK_MASK)) * MqIdxBlock.SLOT_SIZE;
        long pos = buffer.getLong(slot);
        lastGetTimestamp = buffer.getLong(slot + 8);
        lastGetSize = buffer.getInt(slot + 16);
        lastGetRaftIndex = buffer.getLong(slot + 20);
        return lastGetSize == 0 ? -1 : pos;
    }

    static void decode(ByteBuffer src, int itemCount, MqIdxBlock b) {
        ByteBuffer buffer = b.buffer;
        CRC32C crc = new CRC32C();
        for (int i = 0; i < itemCount; i++) {
            int recStart = i * MqIdxBlock.ITEM_LEN;
            long pos = src.getLong(recStart);
            long timestamp = src.getLong(recStart + 8);
            // reserved at recStart + 16, not cached
            int itemSize = src.getInt(recStart + 24);
            int actualCrc = src.getInt(recStart + 28);
            // no item: a pre-allocated file that was never written
            if (pos == 0 && timestamp == 0 && itemSize == 0 && actualCrc == 0) {
                continue;
            }
            RaftUtil.updateCrc(crc, src, recStart, MqIdxBlock.ITEM_LEN - 4);
            if (actualCrc != (int) crc.getValue()) {
                // TODO recover use raft idx/log data
                throw new ChecksumException("mq idx crc check failed: queue=" + b.owner.queueId
                        + ", seq=" + (b.startSeq + i));
            }
            crc.reset();
            int offset = i * MqIdxBlock.SLOT_SIZE;
            buffer.putLong(offset, pos);
            buffer.putLong(offset + 8, timestamp);
            buffer.putInt(offset + 16, itemSize);
            buffer.putLong(offset + 20, 0L);
        }
    }

    /**
     * Removes and returns the fifo head block, or null. The caller must ensure the block is
     * fully flushed before dropping it.
     */
    MqIdxBlock remove() {
        MqIdxBlock b = fifo.pollFirst();
        if (b == null) {
            return null;
        }
        b.owner.removeFirst(b);
        return b;
    }

    /**
     * Discards flushed blocks while over the threshold; stops at the first block not fully
     * flushed. Called when a block is sealed, and by the flush path when writeFinishSeq advances.
     * Tail blocks are not counted: they belong to the active append window, not the cache.
     */
    void evict() {
        while (fifo.size() > maxCachedBlocks) {
            MqIdxBlock b = fifo.getFirst();
            if (b == null || b.owner.writeFinishSeq < b.lastSeq()) {
                break;
            }
            remove();
        }
        if (blockFuture != null && fifo.size() <= maxCachedBlocks) {
            completeBlockFuture();
        }
    }

    /**
     * Must be idempotent.
     */
    FiberFuture<Void> close() {
        if (closeFuture != null) {
            return closeFuture;
        }
        markClose = true;
        completeBlockFuture();
        closeFuture = FutureFrame.startWaitFiber("mqIdxClose-" + groupConfig.groupId,
                groupConfig.fiberGroup, createCloseFrame());
        return closeFuture;
    }

    private FiberFrame<Void> createCloseFrame() {
        MutableBool flusherStopped = new MutableBool(false);
        ArrayList<MqIdxQueue> qs = new ArrayList<>(queues.size());
        MutableInt index = new MutableInt(-1);
        return new SimpleFrame<>("mqIdxClose" + groupConfig.groupId, frame -> {
            if (!flusherStopped.value) {
                flusherStopped.value = true;
                return flusher.stop().await(frame);
            }
            if (index.value < 0) {
                queues.forEach((id, q) -> {
                    qs.add(q);
                });
            }
            index.value++;
            if (index.value >= qs.size()) {
                log.info("mq idx closed, groupId={}", groupConfig.groupId);
                return Fiber.frameReturn();
            }
            return qs.get(index.value).close().await(frame);
        });
    }

    FiberFuture<Void> destroyAllBeforeInstallSnapshot() {
        return close().composeFrame("destroyMqIdx",
                v -> new FileQueue.DeleteFrame(dir, groupConfig.blockIoExecutor, true, true));
    }
}
