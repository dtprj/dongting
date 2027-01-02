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

import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtmq.codec.MqPullReq;
import com.github.dtprj.dongting.dtmq.proto.DtMq;
import com.github.dtprj.dongting.fiber.BaseFiberTest;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.impl.GroupComponents;
import com.github.dtprj.dongting.raft.impl.InitFiberFrame;
import com.github.dtprj.dongting.raft.impl.RaftGroupImpl;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.impl.TailCache;
import com.github.dtprj.dongting.raft.rpc.ReqInfoEx;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.server.RaftReqData;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.raft.store.DefaultRaftLog;
import com.github.dtprj.dongting.raft.store.LogHeader;
import com.github.dtprj.dongting.raft.store.RaftLog;
import com.github.dtprj.dongting.raft.store.StatusManager;
import com.github.dtprj.dongting.raft.test.MockExecutors;
import com.github.dtprj.dongting.test.TestDir;
import com.github.dtprj.dongting.test.WaitUtil;
import com.github.dtprj.dongting.util.MockDtTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.zip.CRC32C;

import static com.github.dtprj.dongting.raft.impl.RaftTaskTest.buildTestReqData;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

class MqPullTest extends BaseFiberTest {
    private final List<RaftTask> items = new ArrayList<>();
    private RaftGroupConfigEx config;
    private MqServerConfig serverConfig;
    private RaftStatusImpl rs;
    private StatusManager statusManager;
    private DefaultRaftLog raftLog;
    private DtMQ mq;
    private int logReadCount;
    private Runnable beforeLogRead;

    @BeforeEach
    void setup() throws Exception {
        config = new RaftGroupConfigEx(1, "1", "");
        config.dataDir = TestDir.testDir(MqPullTest.class.getSimpleName());
        config.fiberGroup = fiberGroup;
        config.blockIoExecutor = MockExecutors.ioExecutor();
        rs = new RaftStatusImpl(1, dispatcher.ts);
        config.raftStatus = rs;
        config.ts = rs.ts;
        rs.tailCache = new TailCache(config, rs);
        config.logFileSize = 16384;
        config.idxItemsPerFile = 512;
        config.idxCacheSize = 512;
        config.idxFlushThreshold = 256;
        statusManager = new StatusManager(config);
        raftLog = new DefaultRaftLog(config, statusManager, null);
        serverConfig = new MqServerConfig();
        serverConfig.mqIdxItemsPerFile = 256;
        serverConfig.mqIdxCacheBlocks = 8;
        serverConfig.mqIdxFlushThreshold = Integer.MAX_VALUE;
        serverConfig.mqIdxFlushBatchItems = 128;
        serverConfig.mqIdxFlushIntervalMillis = tick(60_000);
        mq = new DtMQ(config, serverConfig);
        GroupComponents components = new GroupComponents();
        components.groupConfig = config;
        components.raftStatus = rs;
        components.fiberGroup = fiberGroup;
        components.stateMachine = mq;
        components.raftLog = (RaftLog) Proxy.newProxyInstance(RaftLog.class.getClassLoader(),
                new Class<?>[]{RaftLog.class}, (proxy, method, args) -> {
                    if (method.getName().equals("read")) {
                        logReadCount += (int) args[3];
                        if (beforeLogRead != null) {
                            beforeLogRead.run();
                        }
                    }
                    try {
                        return method.invoke(raftLog, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        mq.setRaftGroup(new RaftGroupImpl(components));
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                return Fiber.call(statusManager.initStatusFile(), this::initLog);
            }

            private FrameCallResult initLog(Void unused) {
                InitFiberFrame.initRaftStatus(rs, fiberGroup, new RaftServerConfig());
                return Fiber.call(raftLog.init(), result -> {
                    leader();
                    return mq.start().await(this::justReturn);
                });
            }
        });
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            await(mq::stop);
            await(() -> FiberFuture.allOf("closePullTest", raftLog.close(), statusManager.close(true)));
        } finally {
            doInFiber(() -> rs.tailCache.cleanAll());
            items.forEach(item -> item.reqData.release());
        }
    }

    private void leader() {
        rs.setRole(RaftRole.leader);
        rs.setGroupReady(true);
        rs.setLeaseStartNanos(System.nanoTime());
        rs.setElectTimeoutNanos(tick(600_000L) * 1_000_000);
        rs.copyShareStatus();
    }

    private void await(Supplier<FiberFuture<Void>> action) throws Exception {
        doInFiber(new FiberFrame<>() {
            @Override
            public FrameCallResult execute(Void input) {
                return action.get().await(this::justReturn);
            }
        });
    }

    private RaftTask item(long queueId, int totalLen) {
        return item(queueId, totalLen, 0);
    }

    private RaftTask item(long queueId, int totalLen, int prefix) {
        byte[] header = {1, 2, 3, 4};
        byte[] body = new byte[totalLen - LogHeader.computeTotalLen(header.length, 0) - 4];
        Arrays.fill(body, (byte) (items.size() + 1));
        RaftReqData rd = buildTestReqData(LogHeader.TYPE_NORMAL, 2, header, body,
                totalLen >= RaftServerConfig.GATHERING_WRITE_THRESHOLD, prefix);
        rd.index = items.size() + 1;
        rd.term = 1;
        rd.prevLogTerm = rd.index == 1 ? 0 : 1;
        rd.bizKey = queueId;
        LogHeader.writeAndComputeCrc(rd, new CRC32C(), rd.buffer.getBuffer());
        RaftTask task = new RaftTask(rd, null, null, false);
        items.add(task);
        return task;
    }

    private void append(RaftTask... batch) throws Exception {
        long lastIndex = batch[batch.length - 1].reqData.index;
        doInFiber(new FiberFrame<>() {
            private int next;

            @Override
            public FrameCallResult execute(Void input) {
                return Fiber.call(raftLog.append(Arrays.asList(batch)), this::waitForce);
            }

            private FrameCallResult waitForce(Void unused) {
                if (rs.lastForceLogIndex < lastIndex) {
                    return rs.logForceFinishCondition.await(tick(1000), this::waitForce);
                }
                return apply(null);
            }

            private FrameCallResult apply(Object unused) {
                if (next < batch.length) {
                    RaftTask task = batch[next++];
                    task.reqData.retain();
                    rs.tailCache.put(task.reqData.index, task);
                    rs.tailCache.removePending(task);
                    return mq.exec(task).await(this::apply);
                }
                rs.lastLogIndex = lastIndex;
                rs.commitIndex = lastIndex;
                rs.setLastApplied(lastIndex);
                return Fiber.frameReturn();
            }
        });
    }

    private static final class Pull {
        final CompletableFuture<WritePacket> result = new CompletableFuture<>();
        DtMq.MqPullResp decoded;
        MqPull pull;
    }

    private Pull pull(long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis) throws Exception {
        return pull(queueId, fromSeq, limit, bytesLimit, waitMillis, new DtTime(tick(30_000), TimeUnit.MILLISECONDS));
    }

    private Pull pull(long queueId, long fromSeq, int limit, int bytesLimit, long waitMillis, DtTime deadline)
            throws Exception {
        Pull p = new Pull();
        ReqContext reqContext = new ReqContext() {
            @Override
            public DtTime getTimeout() {
                return deadline;
            }

            @Override
            public DtChannel getDtChannel() {
                return null;
            }

            @Override
            public void writeRespInBizThreads(WritePacket resp) {
                p.result.complete(resp);
            }
        };
        ReadPacket<MqPullReq> reqFrame = new ReadPacket<>();
        reqFrame.setBody(new MqPullReq(1, queueId, fromSeq, limit, bytesLimit, waitMillis));
        ReqInfoEx<MqPullReq> reqInfo = new ReqInfoEx<>(reqFrame, reqContext, null);
        doInFiber(() -> {
            Set<MqPull> before = new HashSet<>(mq.activePulls);
            MqPullRespPacket resp = mq.pull(reqInfo);
            if (resp != null) {
                p.result.complete(resp);
            } else {
                for (MqPull pull : mq.activePulls) {
                    if (!before.contains(pull)) {
                        p.pull = pull;
                    }
                }
            }
        });
        return p;
    }

    private Pull waitingPull(long queueId) throws Exception {
        Pull p = pull(queueId, 0, 10, 4096, tick(20_000));
        waitForWatch(p, queueId);
        return p;
    }

    private void waitForWatch(Pull p, long queueId) {
        WaitUtil.waitUtil(true, () -> {
            HashSet<MqPull> set = mq.waitingPulls.get(queueId);
            return set != null && set.contains(p.pull);
        }, tick(3000), fiberGroup.getExecutor());
        assertFalse(p.result.isDone());
    }

    private void assertRecords(Pull p, RaftTask... expected) throws Exception {
        MqPullRespPacket resp = (MqPullRespPacket) p.result.get(tick(3000), TimeUnit.MILLISECONDS);
        try {
            ByteBuffer encoded = ByteBuffer.allocate(resp.actualSize());
            ByteBuffer dest = ByteBuffer.allocate(64);
            EncodeContext context = new EncodeContext(null);
            boolean finished;
            do {
                finished = resp.encode(context, dest);
                dest.flip();
                encoded.put(dest);
                dest.clear();
                if (resp.hasPreEncodedBuffer()) {
                    assertFalse(finished);
                    ByteBuffer segment = resp.getPreEncodedBuffer();
                    context.pending += segment.remaining();
                    encoded.put(segment);
                }
            } while (!finished);
            assertEquals(resp.actualSize(), encoded.position());
            assertEquals(resp.actualBodySize(), resp.getTotalPreEncodedBufferSize());
            encoded.flip().position(resp.actualSize() - resp.actualBodySize());
            p.decoded = DtMq.MqPullResp.parseFrom(encoded.slice());
            ByteBuffer actual = p.decoded.getRecords().asReadOnlyByteBuffer();
            for (RaftTask task : expected) {
                ByteBuffer record = task.reqData.buffer.getBuffer().duplicate();
                ByteBuffer part = actual.slice();
                part.limit(task.reqData.totalLen);
                assertEquals(record, part, "raw record at raft index " + task.reqData.index);
                actual.position(actual.position() + task.reqData.totalLen);
            }
            assertFalse(actual.hasRemaining());
        } finally {
            resp.clean();
        }
    }

    private void assertQueue(Pull p, long queueId, long from, int count, boolean truncated) {
        assertEquals(queueId, p.decoded.getQueueId());
        assertEquals(from, p.decoded.getFromSeq());
        assertEquals(count, p.decoded.getCount());
        assertEquals(truncated, p.decoded.getTruncated());
    }

    private void assertStopped(Pull p) throws Exception {
        WritePacket resp = p.result.get(tick(3000), TimeUnit.MILLISECONDS);
        assertEquals(CmdCodes.RAFT_GROUP_STOPPED, resp.respCode);
        resp.clean();
    }

    private void assertClean() throws Exception {
        doInFiber(() -> {
            assertTrue(mq.activePulls.isEmpty());
            assertEquals(0, mq.waitingPulls.size());
            assertTrue(mq.waitingPullsByWatchDeadline.isEmpty());
        });
    }

    @Test
    void testCacheBatchAndLimits() throws Exception {
        RaftTask a = item(11, 128);
        RaftTask b = item(22, 160);
        RaftTask c = item(11, 192);
        RaftTask d = item(11, 96);
        append(a, b, c, d);
        Pull all = pull(11, 0, Integer.MAX_VALUE, Integer.MAX_VALUE, 0);
        assertRecords(all, a, c, d);
        assertQueue(all, 11, 0, 3, false);

        doInFiber(() -> serverConfig.maxPullLimit = 2);
        Pull countLimit = pull(11, 0, Integer.MAX_VALUE, 4096, 0);
        assertRecords(countLimit, a, c);
        assertQueue(countLimit, 11, 0, 2, false);
        doInFiber(() -> {
            serverConfig.maxPullLimit = 1024;
            serverConfig.maxPullBytesLimit = 319;
        });
        Pull bytesLimit = pull(11, 0, 10, Integer.MAX_VALUE, 0);
        // c crosses the soft byte limit (128 + 192 > 319) and is still returned
        assertRecords(bytesLimit, a, c);
        assertQueue(bytesLimit, 11, 0, 2, false);

        for (int maxBytes : new int[]{1, 191}) {
            Pull oversized = pull(11, 1, 10, maxBytes, tick(20_000));
            assertRecords(oversized, c);
            assertQueue(oversized, 11, 1, 1, false);
        }
        Pull empty = pull(11, 3, 10, 4096, 0);
        assertRecords(empty);
        assertQueue(empty, 11, 3, 0, false);
        Pull absent = pull(99, 17, 10, 4096, 0);
        assertRecords(absent);
        assertQueue(absent, 99, 17, 0, false);
        assertEquals(0, logReadCount);
        assertClean();
    }

    @Test
    void testMixedCacheAndDiskWithEviction() throws Exception {
        RaftTask a = item(1, 128);
        RaftTask b = item(2, 160);
        append(a, b);
        doInFiber(() -> rs.tailCache.cleanAll());
        int threshold = RaftServerConfig.GATHERING_WRITE_THRESHOLD;
        int prefix = 3;
        RaftTask small = item(1, threshold - 1, prefix);
        RaftTask large = item(1, threshold, prefix);
        RaftTask last = item(1, threshold + 1);
        append(small, large, last);
        beforeLogRead = () -> {
            rs.tailCache.cleanAll();
            for (RaftTask task : new RaftTask[]{large, last}) {
                task.reqData.release();
                items.remove(task);
                assertFalse(task.reqData.buffer.isReleased());
            }
        };
        ByteBuffer smallSource = small.reqData.buffer.getBuffer();
        Pull mixed = pull(1, 0, 10, 65536, 0);
        assertRecords(mixed, a, small, large, last);
        assertQueue(mixed, 1, 0, 4, false);
        assertEquals(1, logReadCount);
        assertEquals(prefix, smallSource.position());
        assertEquals(prefix + threshold - 1, smallSource.limit());
        assertTrue(large.reqData.buffer.isReleased());
        assertTrue(last.reqData.buffer.isReleased());
        assertClean();
    }

    @Test
    void testCachedResponseCleanupWithoutSend() throws Exception {
        RaftTask task = item(1, RaftServerConfig.GATHERING_WRITE_THRESHOLD);
        append(task);
        Pull cached = pull(1, 0, 1, 65536, 0);
        MqPullRespPacket resp = (MqPullRespPacket) cached.result.get(tick(3000), TimeUnit.MILLISECONDS);
        doInFiber(() -> {
            rs.tailCache.cleanAll();
            task.reqData.release();
            items.remove(task);
            assertFalse(task.reqData.buffer.isReleased());
        });
        resp.clean();
        assertTrue(task.reqData.buffer.isReleased());
        assertEquals(0, logReadCount);
        assertClean();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMixedReadCleanup(boolean expire) throws Exception {
        append(item(1, 128));
        doInFiber(() -> rs.tailCache.cleanAll());
        RaftTask task = item(1, RaftServerConfig.GATHERING_WRITE_THRESHOLD);
        append(task);
        MockDtTime deadline = new MockDtTime(rs.ts, tick(30_000), TimeUnit.MILLISECONDS);
        beforeLogRead = () -> {
            if (expire) {
                deadline.markTimeout();
            } else {
                mq.cancelPendingPulls();
            }
            rs.tailCache.cleanAll();
            task.reqData.release();
            items.remove(task);
            assertFalse(task.reqData.buffer.isReleased());
        };
        Pull p = pull(1, 0, 10, 65536, 0, deadline);
        if (expire) {
            WaitUtil.waitUtil(true, () -> p.pull.done, tick(3000), fiberGroup.getExecutor());
            assertFalse(p.result.isDone());
        } else {
            assertStopped(p);
        }
        assertEquals(1, logReadCount);
        assertTrue(task.reqData.buffer.isReleased());
        assertClean();
    }

    @Test
    void testDiskIndexesAfterEvictionAndRestore() throws Exception {
        RaftTask[] batch = new RaftTask[260];
        Arrays.setAll(batch, i -> item(1, 64));
        append(batch);
        doInFiber(() -> mq.manager.register(2, 130));
        RaftTask restored = item(2, 64);
        append(restored);
        await(() -> mq.manager.flusher.flushAll());
        doInFiber(() -> {
            assertNotNull(mq.manager.remove());
            assertNotNull(mq.manager.remove());
            assertNull(mq.manager.remove());
            assertEquals(-1, mq.manager.getIdxItemInCache(1, 126));
        });
        Pull evicted = pull(1, 220, 40, 4096, 0);
        assertRecords(evicted, Arrays.copyOfRange(batch, 220, 260));
        assertQueue(evicted, 1, 220, 40, false);
        assertEquals(36, logReadCount);

        doInFiber(() -> rs.tailCache.cleanAll());

        await(() -> mq.startInstall(false));
        doInFiber(() -> {
            mq.manager.register(1, 260);
            mq.manager.register(2, 131);
            assertEquals(0, mq.manager.queues.get(1).blocks.size());
            assertEquals(0, mq.manager.queues.get(2).blocks.size());
        });
        await(() -> mq.installSnapshot(0, 0, 0, true, null));
        Pull disk = pull(1, 254, 10, 4096, 0);
        assertRecords(disk, Arrays.copyOfRange(batch, 254, 260));
        assertQueue(disk, 1, 254, 6, false);

        for (int maxBytes : new int[]{1, 63}) {
            int reads = logReadCount;
            Pull oversized = pull(1, 254, 10, maxBytes, tick(20_000));
            assertRecords(oversized, batch[254]);
            assertQueue(oversized, 1, 254, 1, false);
            assertEquals(reads + 1, logReadCount);
        }

        doInFiber(() -> rs.firstValidPos = config.logFileSize);
        Pull old = pull(1, 1, 10, 4096, tick(20_000));
        assertRecords(old);
        assertQueue(old, 1, 256, 0, true);
        Pull oldRestored = pull(2, 129, 10, 4096, tick(20_000));
        assertRecords(oldRestored);
        assertQueue(oldRestored, 2, 130, 0, true);
        Pull zero = pull(1, 0, 2, 4096, 0);
        assertRecords(zero, batch[256], batch[257]);
        assertQueue(zero, 1, 256, 2, false);
        Pull zeroRestored = pull(2, 0, 3, 4096, 0);
        assertRecords(zeroRestored, restored);
        assertQueue(zeroRestored, 2, 130, 1, false);
        assertClean();
    }

    @Test
    void testPullFromZeroedHeadBlockPrefix() throws Exception {
        doInFiber(() -> mq.manager.register(2, 300));
        RaftTask item = item(2, 64);
        append(item);
        // the idx file is absent, so slots 256..299 of the installed head block stay unwritten
        Pull truncated = pull(2, 280, 10, 4096, 0);
        assertRecords(truncated);
        assertQueue(truncated, 2, 300, 0, true);
        assertEquals(0, logReadCount);
        Pull rest = pull(2, 300, 10, 4096, 0);
        assertRecords(rest, item);
        assertQueue(rest, 2, 300, 1, false);

        // the flush persists the zeroed prefix, a restarted manager reads it back from disk
        await(() -> mq.manager.flusher.flushAll());
        await(() -> mq.startInstall(false));
        doInFiber(() -> mq.manager.register(2, 301));
        await(() -> mq.installSnapshot(0, 0, 0, true, null));
        Pull disk = pull(2, 280, 10, 4096, 0);
        assertRecords(disk);
        assertQueue(disk, 2, 300, 0, true);
        assertClean();
    }

    @Test
    void testIndependentLongPollsAndTimeout() throws Exception {
        Pull first = waitingPull(99);
        Pull second = waitingPull(100);
        doInFiber(() -> assertNull(mq.manager.queues.get(99)));
        RaftTask task = item(99, 128);
        append(task);
        assertRecords(first, task);
        assertQueue(first, 99, 0, 1, false);
        waitForWatch(second, 100);
        doInFiber(() -> {
            assertNull(mq.waitingPulls.get(99));
            assertEquals(1, mq.activePulls.size());
            assertTrue(mq.activePulls.contains(second.pull));
            assertTrue(mq.waitingPullsByWatchDeadline.contains(second.pull));
        });
        RaftTask other = item(100, 128);
        append(other);
        assertRecords(second, other);
        assertQueue(second, 100, 0, 1, false);
        assertClean();

        long start = System.nanoTime();
        Pull timeout = pull(99, 1, 10, 4096, tick(30));
        assertRecords(timeout);
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(tick(30)));
        assertQueue(timeout, 99, 1, 0, false);
        assertClean();
    }

    @Test
    void testExpiredRequestIsDropped() throws Exception {
        // the wait is not clamped to the request deadline, but a pull that resumes after it is still dropped
        MockDtTime deadline = new MockDtTime(rs.ts, tick(30_000), TimeUnit.MILLISECONDS);
        Pull expired = pull(99, 0, 10, 4096, tick(60_000), deadline);
        waitForWatch(expired, 99);
        deadline.markTimeout();
        doInFiber(expired.pull::resume);
        assertFalse(expired.result.isDone());
        assertClean();

        // expired on arrival
        Pull arrived = pull(99, 0, 10, 4096, 0, new DtTime(rs.ts, -1, TimeUnit.MILLISECONDS));
        assertNull(arrived.pull);
        assertFalse(arrived.result.isDone());
        assertClean();
    }

    @Test
    void testCancellationAndLifecycleCleanup() throws Exception {
        Pull first = waitingPull(1);
        Pull second = waitingPull(1);
        doInFiber(first.pull::cancel);
        assertStopped(first);
        waitForWatch(second, 1);
        doInFiber(() -> {
            assertEquals(1, mq.activePulls.size());
            assertEquals(1, mq.waitingPulls.get(1).size());
            mq.cancelPendingPulls();
        });
        assertStopped(second);
        assertClean();

        Pull install = waitingPull(1);
        await(() -> mq.startInstall(false));
        assertStopped(install);
        assertClean();
        await(() -> mq.installSnapshot(0, 0, 0, true, null));
        Pull stop = waitingPull(2);
        await(mq::stop);
        assertStopped(stop);
        assertStopped(pull(2, 0, 10, 4096, 0));
        assertClean();
    }
}
