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

import com.github.dtprj.dongting.fiber.BaseFiberTest;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.test.MockExecutors;
import com.github.dtprj.dongting.test.TestDir;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
class MqIdxFlusherTest extends BaseFiberTest {

    private static final long FILE_SIZE = 256L * MqIdxBlock.ITEM_LEN;

    private File dir;
    private RaftGroupConfigEx config;
    private MqServerConfig mqConfig;
    private RaftStatusImpl raftStatus;
    private MqIdxManager manager;

    @BeforeEach
    void setup() {
        dir = TestDir.createTestDir(MqIdxFlusherTest.class.getSimpleName());
        RaftGroupConfigEx c = new RaftGroupConfigEx(1, "1", "1");
        c.blockIoExecutor = MockExecutors.ioExecutor();
        RaftStatusImpl rs = new RaftStatusImpl(1, dispatcher.ts);
        c.raftStatus = rs;
        c.ts = rs.ts;
        c.fiberGroup = fiberGroup;
        config = c;
        MqServerConfig mc = new MqServerConfig();
        mc.mqIdxItemsPerFile = 256; // 2 blocks per file
        mc.mqIdxCacheBlocks = 64;
        mc.mqIdxFlushThreshold = 64;
        mc.mqIdxFlushBatchItems = 128;
        mc.mqIdxFlushIntervalMillis = 60_000;
        mqConfig = mc;
        raftStatus = rs;
    }

    private MqIdxManager createManager() throws Exception {
        AtomicReference<MqIdxManager> ref = new AtomicReference<>();
        doInFiber(() -> ref.set(new MqIdxManager(config, mqConfig, dir)));
        return ref.get();
    }

    // dispatcher thread only; the returned future is ignored: no head load is pending
    // at these call sites
    private void appendItems(long queueId, int fromInclusive, int toExclusive) {
        appendItems(queueId, 0, fromInclusive, toExclusive);
    }

    // pos = seq * 10 + base, so queues can map to disjoint log position ranges
    private void appendItems(long queueId, long posBase, int fromInclusive, int toExclusive) {
        for (long seq = fromInclusive; seq < toExclusive; seq++) {
            manager.appendAsync(queueId, seq * 10 + posBase, seq * 100, (int) seq + 1, seq + 1);
        }
    }

    private FiberFrame<Void> waitUntil(BooleanSupplier cond) {
        return new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                if (cond.getAsBoolean()) {
                    return Fiber.frameReturn();
                }
                return Fiber.sleep(1, this);
            }
        };
    }

    private File idxFile(long queueId, long startPos) {
        return new File(new File(dir, String.valueOf(queueId)), String.format("%020d", startPos));
    }

    private byte[] readFile(long queueId, long startPos) throws Exception {
        File f = idxFile(queueId, startPos);
        assertTrue(f.exists());
        return Files.readAllBytes(f.toPath());
    }

    private void assertRecords(byte[] data, long fileStartSeq, long fromSeq, long toSeq) {
        ByteBuffer buf = ByteBuffer.wrap(data);
        CRC32C crc = new CRC32C();
        for (long seq = fromSeq; seq <= toSeq; seq++) {
            int off = (int) (seq - fileStartSeq) * MqIdxBlock.ITEM_LEN;
            assertEquals(seq * 10, buf.getLong(off), "pos of seq " + seq);
            assertEquals(seq * 100, buf.getLong(off + 8), "timestamp of seq " + seq);
            assertEquals(0L, buf.getLong(off + 16), "reserved of seq " + seq);
            assertEquals((int) seq + 1, buf.getInt(off + 24), "size of seq " + seq);
            crc.reset();
            crc.update(data, off, MqIdxBlock.ITEM_LEN - 4);
            assertEquals((int) crc.getValue(), buf.getInt(off + 28), "crc of seq " + seq);
        }
    }

    @Test
    void testCleanupDeferredUntilForced() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // the threshold round writes seq 0..127 with a mid-file batch: no force
                appendItems(1, 0, 128);
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 127 && !q.flushing),
                        this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(-1, q.forceFinishSeq);
                // the whole queue is below firstValidPos; the dirty tail must hold off
                // deletion until the flush-all force discharges it
                raftStatus.firstValidPos = 1280;
                return manager.flusher.flushAll().await(this::afterFlushAll);
            }

            private FrameCallResult afterFlushAll(Void v) {
                // the anchored round found its file intact and forced the tail
                assertEquals(127, manager.queues.get(1).forceFinishSeq);
                return Fiber.call(waitUntil(() -> !idxFile(1, 0).exists()), this::afterCleanup);
            }

            private FrameCallResult afterCleanup(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testTriggerFlush() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // the first seal requests a round; the loop starts it with target 127
                appendItems(1, 0, 128);
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 127 && !q.flushing), this::phase2);
            }

            private FrameCallResult phase2(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(127, q.writeFinishSeq);
                assertEquals(-1, q.forceFinishSeq);
                assertTrue(q.isDirty());
                // all three seals land before the loop wakes, so the loop batches them into
                // one round with the final target 511
                appendItems(1, 128, 512);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 511 && !q.flushing), this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(511, q.writeFinishSeq);
                // both files are completed by the round, and a file-completing batch always forces
                assertEquals(511, q.forceFinishSeq);
                assertFalse(q.isDirty());
                return manager.close().await(this::justReturn);
            }
        });
        byte[] f0 = readFile(1, 0);
        assertEquals(FILE_SIZE, f0.length);
        assertRecords(f0, 0, 0, 255);
        byte[] f1 = readFile(1, FILE_SIZE);
        assertEquals(FILE_SIZE, f1.length);
        assertRecords(f1, 256, 256, 511);
    }

    @Test
    void testFlushAll() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 100);
                appendItems(2, 0, 300);
                return manager.flusher.flushAll().await(this::afterFlushAll);
            }

            private FrameCallResult afterFlushAll(Void v) {
                MqIdxQueue q1 = manager.queues.get(1);
                MqIdxQueue q2 = manager.queues.get(2);
                assertEquals(99, q1.writeFinishSeq);
                assertEquals(99, q1.forceFinishSeq);
                assertEquals(299, q2.writeFinishSeq);
                assertEquals(299, q2.forceFinishSeq);
                assertFalse(q1.isDirty());
                assertFalse(q2.isDirty());
                // nothing dirty, the second flush-all finishes without any io
                return manager.flusher.flushAll().await(this::afterSecond);
            }

            private FrameCallResult afterSecond(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
        byte[] q1f0 = readFile(1, 0);
        assertRecords(q1f0, 0, 0, 99);
        byte[] q2f0 = readFile(2, 0);
        assertRecords(q2f0, 0, 0, 255);
        byte[] q2f1 = readFile(2, FILE_SIZE);
        assertRecords(q2f1, 256, 256, 299);
    }

    @Test
    void testFlushAllPureForce() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // stop exactly at a seal: the threshold round writes seq 0..127, no force mid-file
                appendItems(1, 0, 128);
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 127 && !q.flushing), this::afterTrigger);
            }

            private FrameCallResult afterTrigger(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(127, q.writeFinishSeq);
                assertEquals(-1, q.forceFinishSeq);
                // nothing new to write: flush-all targets writeFinishSeq and issues a pure force
                return manager.flusher.flushAll().await(this::afterFlushAll);
            }

            private FrameCallResult afterFlushAll(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(127, q.writeFinishSeq);
                assertEquals(127, q.forceFinishSeq);
                assertFalse(q.isDirty());
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testFlushAllUpgradesRunningRound() throws Exception {
        config.ioRetryInterval = new int[]{20, 20, 20, 20, 20, 20, 20, 20};
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            private FiberFuture<Void> flushFut1;
            private FiberFuture<Void> flushFut2;

            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // occupy the second idx file path with a directory: the round's file
                // allocation keeps failing, so the round (target 299) stays in flight
                assertTrue(idxFile(1, FILE_SIZE).mkdirs());
                appendItems(1, 0, 300);
                MqIdxQueue q = manager.queues.get(1);
                // monotonic and stable while the round sits in the alloc retry loop
                return Fiber.call(waitUntil(() -> q.flushing && q.writeFinishSeq >= 255),
                        this::anchor);
            }

            private FrameCallResult anchor(Void v) {
                appendItems(1, 0, 300, 512);
                // the first flush-all anchors target 511: the stuck round (target 299)
                // must be upgraded to it, otherwise the waiter never completes
                flushFut1 = manager.flusher.flushAll();
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.flushForce && q.flushTargetSeq >= 511),
                        this::secondRound);
            }

            private FrameCallResult secondRound(Void v) {
                // the second request arrives while the first round is still in flight:
                // its waiter must ride a fresh round and see the newer data forced
                appendItems(1, 0, 512, 556);
                flushFut2 = manager.flusher.flushAll();
                // the loop has upgraded the round; free the path for the alloc retry
                assertTrue(idxFile(1, FILE_SIZE).delete());
                return flushFut1.await(this::afterFirst);
            }

            private FrameCallResult afterFirst(Void v) {
                return flushFut2.await(this::afterSecond);
            }

            private FrameCallResult afterSecond(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(555, q.forceFinishSeq);
                assertEquals(555, q.writeFinishSeq);
                assertFalse(q.isDirty());
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testPeriodicFlush() throws Exception {
        mqConfig.mqIdxFlushIntervalMillis = 1;
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 50);
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.forceFinishSeq >= 49), this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(49, q.writeFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testEvictionAfterFlush() throws Exception {
        mqConfig.mqIdxCacheBlocks = 1;
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 600);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(599, q.writeFinishSeq);
                // the fifo is evicted down to the cache limit; the tail block is not counted
                assertEquals(2, q.blocks.size());
                assertEquals(384, q.firstSeqInCache);
                assertEquals(-1, manager.getIdxItemInCache(1, 383));
                assertEquals(384 * 10, manager.getIdxItemInCache(1, 384));
                assertEquals(512 * 10, manager.getIdxItemInCache(1, 512));
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testRestore() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 400);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                assertEquals(399 * 10, manager.getIdxItemInCache(1, 399));
                assertEquals(400, manager.lastGetRaftIndex);
                return manager.close().await(this::justReturn);
            }
        });

        // restart-like: register rewinds to nextSeq 400; initQueue attached both files
        manager = createManager();
        manager.register(1, 400);
        assertFalse(manager.queues.get(1).needAllocateFile());
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                return manager.appendAsync(1, 400 * 10, 400 * 100, 401, 401).await(this::afterHeadLoad);
            }

            private FrameCallResult afterHeadLoad(Void v) {
                // seq 384..399 are loaded from disk; seq 400 is appended after the load
                assertEquals(384, manager.queues.get(1).firstSeqInCache);
                assertEquals(384 * 10, manager.getIdxItemInCache(1, 384));
                assertEquals(0, manager.lastGetRaftIndex);
                assertEquals(399 * 10, manager.getIdxItemInCache(1, 399));
                assertEquals(0, manager.lastGetRaftIndex);
                assertEquals(-1, manager.getIdxItemInCache(1, 383));
                assertEquals(-1, manager.getIdxItemInCache(1, 401));
                assertEquals(400 * 10, manager.getIdxItemInCache(1, 400));
                assertEquals(401, manager.lastGetRaftIndex);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                MqIdxQueue q = manager.queues.get(1);
                assertEquals(400, q.writeFinishSeq);
                assertEquals(400, q.forceFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
        // the rewrite into the attached file is idempotent: 384..399 survive, 400 appended
        byte[] f1 = readFile(1, FILE_SIZE);
        assertRecords(f1, 256, 256, 400);
    }

    @Test
    void testCloseGuards() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            private FiberFuture<Void> closeFuture;

            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 10);
                closeFuture = manager.close();
                return closeFuture.await(this::afterClose);
            }

            private FrameCallResult afterClose(Void v) {
                assertSame(closeFuture, manager.close());
                FiberFuture<Void> f = manager.flusher.flushAll();
                assertTrue(f.isDone());
                assertInstanceOf(RaftException.class, f.getEx());
                return Fiber.frameReturn();
            }
        });
    }

    @Test
    void testBelowThresholdNoFlush() throws Exception {
        mqConfig.mqIdxFlushThreshold = 200;
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // 128 pending items never cross the threshold, so no round is ever requested
                appendItems(1, 0, 128);
                MqIdxQueue q = manager.queues.get(1);
                assertFalse(q.flushQueued);
                assertFalse(q.flushing);
                assertEquals(-1, q.writeFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testFlushAllConcurrencyCap() throws Exception {
        mqConfig.mqIdxFlushAllConcurrency = 1;
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 100);
                appendItems(2, 0, 100);
                return manager.flusher.flushAll().await(this::afterFlushAll);
            }

            private FrameCallResult afterFlushAll(Void v) {
                // the second queue is deferred by the concurrency cap, both complete eventually
                assertEquals(99, manager.queues.get(1).forceFinishSeq);
                assertEquals(99, manager.queues.get(2).forceFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testThresholdRoundConcurrencyCap() throws Exception {
        mqConfig.mqIdxFlushAllConcurrency = 1;
        config.ioRetryInterval = new int[]{20, 20, 20, 20, 20, 20, 20, 20};
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // occupy the second idx file path with a directory: the round of q1
                // sticks in the file-alloc retry loop and holds the only round slot
                assertTrue(idxFile(1, FILE_SIZE).mkdirs());
                appendItems(1, 0, 300);
                MqIdxQueue q1 = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q1.flushing && q1.writeFinishSeq >= 255),
                        this::afterStuck);
            }

            private FrameCallResult afterStuck(Void v) {
                // q2 crosses the threshold, but its request only queues behind the stuck round
                appendItems(2, 0, 128);
                MqIdxQueue q2 = manager.queues.get(2);
                return Fiber.call(waitUntil(() -> q2.flushQueued), this::afterQueued);
            }

            private FrameCallResult afterQueued(Void v) {
                assertFalse(manager.queues.get(2).flushing);
                assertTrue(idxFile(1, FILE_SIZE).delete());
                MqIdxQueue q2 = manager.queues.get(2);
                return Fiber.call(waitUntil(() -> q2.writeFinishSeq >= 127 && !q2.flushing),
                        this::afterQ2);
            }

            private FrameCallResult afterQ2(Void v) {
                assertEquals(299, manager.queues.get(1).writeFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
    }

    @Test
    void testCloseWithActiveRound() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 384);
                // the wait condition is monotonic, so it cannot miss: by the first completed
                // batch the round is typically still in flight, and close runs under it
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 127), this::afterRoundStarted);
            }

            private FrameCallResult afterRoundStarted(Void v) {
                return manager.close().await(this::afterClose);
            }

            private FrameCallResult afterClose(Void v) {
                // close waits for the in-flight round to end, no hang
                assertFalse(manager.queues.get(1).flushing);
                return Fiber.frameReturn();
            }
        });
    }

    @Test
    void testFlushAllFailAfterRetryExhausted() throws Exception {
        config.ioRetryInterval = new int[]{1, 1};
        // a dedicated group, because retry exhaustion shuts down the group
        FiberGroup g = new FiberGroup("mqFlushFail", dispatcher);
        dispatcher.startGroup(g).get();
        config.fiberGroup = g;
        manager = new MqIdxManager(config, mqConfig, dir);
        CompletableFuture<Void> testDone = new CompletableFuture<>();
        g.fireFiber("test", new FiberFrame<>() {
            FiberFuture<Void> flushFut;

            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 300);
                // occupy the second idx file path with a directory, so allocation keeps failing
                File bad = idxFile(1, FILE_SIZE);
                assertTrue(bad.mkdirs());
                flushFut = manager.flusher.flushAll();
                return Fiber.call(waitUntil(flushFut::isDone), this::afterFail);
            }

            private FrameCallResult afterFail(Void v) {
                assertInstanceOf(RaftException.class, flushFut.getEx());
                FiberFuture<Void> f2 = manager.flusher.flushAll();
                assertTrue(f2.isDone());
                assertInstanceOf(RaftException.class, f2.getEx());
                testDone.complete(null);
                return Fiber.frameReturn();
            }

            @Override
            protected FrameCallResult handle(Throwable ex) {
                testDone.completeExceptionally(ex);
                return Fiber.frameReturn();
            }
        });
        try {
            testDone.get(5, TimeUnit.SECONDS);
            g.shutdownFuture.get(5, TimeUnit.SECONDS);
        } finally {
            config.fiberGroup = fiberGroup;
        }
    }

    @Test
    void testFlowControl() throws Exception {
        mqConfig.mqIdxCacheBlocks = 1;
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            private final ArrayList<FiberFuture<Void>> futures = new ArrayList<>();

            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                // appends run far ahead of the async io, so the shared block future engages
                for (long seq = 0; seq < 400; seq++) {
                    futures.add(manager.appendAsync(1, seq * 10, seq * 100, (int) seq + 1, seq + 1));
                }
                MqIdxQueue q = manager.queues.get(1);
                return Fiber.call(waitUntil(() -> q.writeFinishSeq >= 399), this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                for (FiberFuture<Void> f : futures) {
                    assertTrue(f.isDone());
                    assertNull(f.getEx());
                }
                assertEquals(400, manager.queues.get(1).nextSeq);
                return manager.close().await(this::justReturn);
            }
        });
        byte[] f0 = readFile(1, 0);
        assertRecords(f0, 0, 0, 255);
        byte[] f1 = readFile(1, FILE_SIZE);
        assertRecords(f1, 256, 256, 399);
    }

    @Test
    void testDestroy() throws Exception {
        manager = createManager();
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 200);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                return manager.destroyAllBeforeInstallSnapshot().await(this::justReturn);
            }
        });
        assertFalse(new File(dir, "1").exists());
        assertTrue(dir.exists());
    }

    @Test
    void testInitQueueGapFailFast() throws Exception {
        File qDir = new File(dir, "1");
        assertTrue(qDir.mkdirs());
        // two full-size files with a hole between them
        for (long startPos : new long[]{0, 2 * FILE_SIZE}) {
            try (RandomAccessFile raf = new RandomAccessFile(
                    new File(qDir, String.format("%020d", startPos)), "rw")) {
                raf.setLength(FILE_SIZE);
            }
        }
        manager = createManager();
        assertThrows(RaftException.class, () -> manager.register(1, 400));
    }

    @Test
    void testCleanupDeleteHeadFiles() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 0, 768);
                appendItems(2, 100_000, 0, 300);
                appendItems(3, 0, 0, 300);
                // the last item pos of q4 f0 is exactly 5120: the keep boundary
                appendItems(4, 2570, 0, 256);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                // queue 1: f0 ends at 2550, f1 at 5110, f2 at 7670; queue 3: f0 at 2550, f1 at 2990
                // the seals recorded the last item pos in memory, cleanup needs no read-back
                MqIdxQueue q1 = manager.queues.get(1);
                assertEquals(2550, q1.getLogFile(0).lastItemPos);
                assertEquals(5110, q1.getLogFile(FILE_SIZE).lastItemPos);
                assertEquals(7670, q1.getLogFile(2 * FILE_SIZE).lastItemPos);
                raftStatus.firstValidPos = 5120;
                // the clean cycle repeats per interval: wait for the deepest expected deletion
                return Fiber.call(waitUntil(() -> !idxFile(1, FILE_SIZE).exists()
                        && !idxFile(3, FILE_SIZE).exists()), this::afterCleanup);
            }

            private FrameCallResult afterCleanup(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
        // queue 1: sealed heads f0/f1 deleted, f2 kept (last item 7670)
        assertFalse(idxFile(1, 0).exists());
        assertFalse(idxFile(1, FILE_SIZE).exists());
        assertTrue(idxFile(1, 2 * FILE_SIZE).exists());
        // queue 2: last item pos far above firstValidPos, kept
        assertTrue(idxFile(2, 0).exists());
        assertTrue(idxFile(2, FILE_SIZE).exists());
        // queue 3: f0 deleted as a sealed head, then the single write file (last item 2990,
        // the queue stopped writing mid-file) is deleted too
        assertFalse(idxFile(3, 0).exists());
        assertFalse(idxFile(3, FILE_SIZE).exists());
        // queue 4: last item pos equals firstValidPos exactly, kept
        assertTrue(idxFile(4, 0).exists());
        // cached blocks of deleted files still hit
        assertEquals(100, manager.getIdxItemInCache(1, 10));
        assertEquals(1000, manager.getIdxItemInCache(1, 100));
        MqIdxQueue q1 = manager.queues.get(1);
        assertEquals(768, q1.nextSeq);
        assertEquals(0, q1.firstSeqInCache);
    }

    @Test
    void testCleanupAfterRestart() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 0, 300);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                return manager.close().await(this::justReturn);
            }
        });

        // restart-like: register rewinds to nextSeq 300; initQueue attached both files, so
        // f0 is a sealed head and f1 is the single write file
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                manager.register(1, 300);
                raftStatus.firstValidPos = 2560;
                // f0 (last item 2550) is deleted by the repeating clean cycles; f1 is kept:
                // lastItemPos is unknown after the restart, the lazy read finds item 299
                // at pos 2990
                return Fiber.call(waitUntil(() -> !idxFile(1, 0).exists()), this::afterCleanup);
            }

            private FrameCallResult afterCleanup(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
        assertTrue(idxFile(1, FILE_SIZE).exists());
    }

    @Test
    void testReviveAfterAllFilesDeleted() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 0, 512);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                // both files deleted: the write point is beyond f1, both are sealed heads
                raftStatus.firstValidPos = 5120;
                return Fiber.call(waitUntil(() -> !idxFile(1, FILE_SIZE).exists()),
                        this::afterCleanup);
            }

            private FrameCallResult afterCleanup(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
        assertFalse(idxFile(1, 0).exists());
        assertFalse(idxFile(1, FILE_SIZE).exists());

        // revive like a restart: the file is lazily re-created at the same name
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                manager.register(1, 512);
                appendItems(1, 0, 512, 640);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                assertEquals(639, manager.queues.get(1).writeFinishSeq);
                return manager.close().await(this::justReturn);
            }
        });
        byte[] f2 = readFile(1, 2 * FILE_SIZE);
        assertRecords(f2, 512, 512, 639);
    }

    @Test
    void testCleanupCrcCheckFail() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 512);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                return manager.close().await(this::justReturn);
            }
        });

        // corrupt the last item of f0 in place: the crc check makes cleanup give up on
        // this queue
        byte[] bad = new byte[MqIdxBlock.ITEM_LEN];
        try (RandomAccessFile raf = new RandomAccessFile(idxFile(1, 0), "rw")) {
            raf.seek(FILE_SIZE - MqIdxBlock.ITEM_LEN);
            raf.readFully(bad);
            for (int i = 0; i < bad.length; i++) {
                bad[i] ^= 0x5a;
            }
            raf.seek(FILE_SIZE - MqIdxBlock.ITEM_LEN);
            raf.write(bad);
        }

        // revive like a restart: a file sealed by the previous process carries its last
        // item pos in memory and skips the read-back, so the corrupted item must live in
        // a freshly loaded file to hit the crc check. q2 is the sentinel proving the
        // clean cycle ran
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                manager.register(1, 512);
                appendItems(2, 0, 100);
                return manager.flusher.flushAll().await(this::afterFlushAll);
            }

            private FrameCallResult afterFlushAll(Void v) {
                raftStatus.firstValidPos = 5120;
                return Fiber.call(waitUntil(() -> !idxFile(2, 0).exists()), this::afterCleanup);
            }

            private FrameCallResult afterCleanup(Void v) {
                return manager.close().await(this::justReturn);
            }
        });
        // the read-back runs every cycle but the crc check fails: lastItemPos stays
        // unknown, nothing is deleted, and the loop stays alive
        assertTrue(idxFile(1, 0).exists());
        assertTrue(idxFile(1, FILE_SIZE).exists());
        assertEquals(-1, manager.queues.get(1).getLogFile(0).lastItemPos);
    }

    @Test
    void testCleanupSkipInUseFile() throws Exception {
        manager = createManager();
        manager.flusher.cleanIntervalMillis = 1;
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                manager.start();
                appendItems(1, 0, 512);
                appendItems(2, 0, 100);
                return manager.flusher.flushAll().await(this::afterFlush);
            }

            private FrameCallResult afterFlush(Void v) {
                // simulate an mq reader holding the head file
                manager.queues.get(1).getLogFile(0).incReaders();
                raftStatus.firstValidPos = 5120;
                // q2 is deletable: its deletion proves a full clean cycle ran
                return Fiber.call(waitUntil(() -> !idxFile(2, 0).exists()), this::afterHeldCycle);
            }

            private FrameCallResult afterHeldCycle(Void v) {
                // the held file is skipped instead of blocking cleanup
                assertTrue(idxFile(1, 0).exists());
                manager.queues.get(1).getLogFile(0).decReaders();
                return Fiber.call(waitUntil(() -> !idxFile(1, FILE_SIZE).exists()),
                        this::afterRelease);
            }

            private FrameCallResult afterRelease(Void v) {
                assertFalse(idxFile(1, 0).exists());
                return manager.close().await(this::justReturn);
            }
        });
    }
}
