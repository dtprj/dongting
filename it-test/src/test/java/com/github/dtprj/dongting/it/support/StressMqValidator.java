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
package com.github.dtprj.dongting.it.support;

import com.github.dtprj.dongting.dtmq.DtMsg;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.dtmq.MqPullResp;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.test.Tick;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Concurrent MQ producer/consumer stress validator.
 * Each queue has one serial producer and one consumer. Confirmed sends are expected to be visible eventually;
 * failed sends are recorded separately because their commit result is unknown, and they are never resent.
 *
 * @author huangli
 */
public class StressMqValidator implements Runnable {
    private static final DtLog log = DtLogs.getLogger(StressMqValidator.class);

    private static final long[] QUEUE_IDS = {1, 2, 3};
    private static final int PAGE_LIMIT = 128;
    private static final int BYTES_LIMIT = 256 * 1024;
    private static final long PULL_WAIT_MILLIS = 50;
    private static final int MAX_CONFIRMED_PENDING = 2000;
    private static final int PRODUCER_JOIN_TIMEOUT_SECONDS = 15;
    private static final int DRAIN_TIMEOUT_SECONDS = 30;
    private static final int CONSUMER_JOIN_TIMEOUT_SECONDS = 10;

    private static final int HEADER_SIZE = 36;
    private static final int MAGIC = 0x4D515354;
    private static final int VERSION = 1;

    private final int groupId;
    private final MqClient client;
    private final StressState state;
    private final StressStats stats;
    private final long seed;
    private final List<QueueModel> queues = new ArrayList<>();
    private final List<Thread> producers = new ArrayList<>();
    private final List<Thread> consumers = new ArrayList<>();
    private final AtomicBoolean consumerStop = new AtomicBoolean();
    private final AtomicLong confirmedSends = new AtomicLong();

    public StressMqValidator(int groupId, MqClient client, StressState state, long seed) {
        this.groupId = groupId;
        this.client = client;
        this.state = state;
        this.stats = state.getStats();
        this.seed = seed;
        for (long queueId : QUEUE_IDS) {
            queues.add(new QueueModel(queueId));
        }
    }

    @Override
    public void run() {
        try {
            log.info("StressMqValidator started, group={}, queues={}, seed={}",
                    groupId, Arrays.toString(QUEUE_IDS), seed);
            initCursors();
            startThreads();
            while (!state.isStopRequested()) {
                Thread.sleep(100);
            }
            if (!state.isFailed()) {
                waitForProducers();
                if (!state.isFailed()) {
                    waitForConfirmedDrain();
                }
                if (!state.isFailed()) {
                    checkConfirmedCount();
                }
            }
            log.info("StressMqValidator stopped, confirmedSends={}, confirmedVerified={}, "
                            + "uncertainSent={}, uncertainObserved={}", confirmedSends.get(),
                    stats.mqConfirmed.get(), stats.mqUncertainSent.get(), stats.mqUncertainObserved.get());
        } catch (InterruptedException e) {
            if (!state.isStopRequested()) {
                state.fail("StressMqValidator interrupted", e);
            }
            log.debug("StressMqValidator interrupted");
        } catch (Throwable e) {
            state.fail("StressMqValidator failed", e);
        } finally {
            consumerStop.set(true);
            joinThreads(producers, TimeUnit.SECONDS.toNanos(Tick.tick(PRODUCER_JOIN_TIMEOUT_SECONDS)));
            joinThreads(consumers, TimeUnit.SECONDS.toNanos(Tick.tick(CONSUMER_JOIN_TIMEOUT_SECONDS)));
        }
    }

    private void initCursors() {
        for (QueueModel queue : queues) {
            MqPullResp probe = client.pull(groupId, queue.queueId, Long.MAX_VALUE / 2, 1, 1, 0);
            if (probe == null || probe.queueId != queue.queueId || probe.count != 0 || probe.truncated
                    || probe.maxSeq < -1) {
                throw new IllegalStateException("Invalid MQ tail probe, queue=" + queue.queueId
                        + ", response=" + (probe == null ? null
                        : "fromSeq=" + probe.fromSeq + ", count=" + probe.count + ", truncated=" + probe.truncated
                        + ", maxSeq=" + probe.maxSeq));
            }
            queue.cursor = probe.maxSeq + 1;
            log.info("MQ queue {} starts at seq {}", queue.queueId, queue.cursor);
        }
    }

    private void startThreads() {
        for (QueueModel queue : queues) {
            Thread consumer = new Thread(() -> consume(queue), "MqConsumer-" + queue.queueId);
            consumer.setUncaughtExceptionHandler((t, e) ->
                    state.fail("Uncaught exception in " + t.getName(), e));
            consumers.add(consumer);
        }
        for (QueueModel queue : queues) {
            Thread producer = new Thread(() -> produce(queue), "MqProducer-" + queue.queueId);
            producer.setUncaughtExceptionHandler((t, e) ->
                    state.fail("Uncaught exception in " + t.getName(), e));
            producers.add(producer);
        }
        for (Thread consumer : consumers) {
            consumer.start();
        }
        for (Thread producer : producers) {
            producer.start();
        }
    }

    private void produce(QueueModel queue) {
        try {
            while (!state.isStopRequested()) {
                boolean hasSlot = false;
                while (!state.isStopRequested()) {
                    synchronized (queue) {
                        if (queue.confirmedUnverified.size() < MAX_CONFIRMED_PENDING) {
                            hasSlot = true;
                            break;
                        }
                    }
                    Thread.sleep(10);
                }
                if (!hasSlot) {
                    return;
                }
                long businessSeq;
                synchronized (queue) {
                    businessSeq = queue.attemptedCount++;
                    queue.inFlightSeq = businessSeq;
                    queue.inFlightObserved = false;
                }
                DtMsg message = createMessage(queue.queueId, businessSeq);
                try {
                    client.send(groupId, message);
                    synchronized (queue) {
                        boolean observed = queue.inFlightObserved;
                        queue.inFlightSeq = -1;
                        queue.inFlightObserved = false;
                        queue.sendBackoffMillis = 0;
                        queue.uncertainLogged = false;
                        if (observed) {
                            stats.mqConfirmed.increment();
                        } else {
                            queue.confirmedUnverified.addLast(businessSeq);
                        }
                    }
                    confirmedSends.incrementAndGet();
                } catch (Exception e) {
                    boolean tolerated = state.handleTransient("StressMqValidator send", groupId, e);
                    boolean observed;
                    boolean logUncertain;
                    long backoffMillis;
                    synchronized (queue) {
                        observed = queue.inFlightObserved;
                        queue.inFlightSeq = -1;
                        queue.inFlightObserved = false;
                        queue.uncertainSent++;
                        logUncertain = !queue.uncertainLogged;
                        queue.uncertainLogged = true;
                        if (tolerated) {
                            queue.sendBackoffMillis = queue.sendBackoffMillis == 0
                                    ? 100 : Math.min(1000, queue.sendBackoffMillis * 2);
                        }
                        backoffMillis = queue.sendBackoffMillis;
                    }
                    stats.mqUncertainSent.incrementAndGet();
                    if (observed) {
                        queue.uncertainObserved++;
                        stats.mqUncertainObserved.incrementAndGet();
                    }
                    if (logUncertain) {
                        log.info("Uncertain MQ send: queue={}, businessSeq={}, error={}",
                                queue.queueId, businessSeq, e.toString());
                    } else {
                        log.debug("Uncertain MQ send: queue={}, businessSeq={}, error={}",
                                queue.queueId, businessSeq, e.toString());
                    }
                    if (!tolerated) {
                        return;
                    }
                    Thread.sleep(backoffMillis);
                }
            }
        } catch (InterruptedException e) {
            log.debug("MqProducer-{} interrupted", queue.queueId);
        } catch (Throwable e) {
            state.fail("StressMqValidator producer failed, queue=" + queue.queueId, e);
        }
    }

    private void consume(QueueModel queue) {
        try {
            while (!consumerStop.get() && !state.isFailed()) {
                long cursor = queue.cursor;
                MqPullResp resp;
                try {
                    resp = client.pull(groupId, queue.queueId, cursor, PAGE_LIMIT, BYTES_LIMIT, PULL_WAIT_MILLIS);
                } catch (Exception e) {
                    if (state.handleTransient("StressMqValidator pull", groupId, e)) {
                        Thread.sleep(100);
                        continue;
                    }
                    return;
                }
                if (resp == null) {
                    state.fail("StressMqValidator null pull response, queue=" + queue.queueId);
                    return;
                }
                if (resp.queueId != queue.queueId) {
                    state.fail("StressMqValidator queueId mismatch, expected=" + queue.queueId
                            + ", actual=" + resp.queueId);
                    return;
                }
                if (resp.truncated) {
                    state.fail("MQ retention removed unverified messages, queue=" + queue.queueId
                            + ", cursor=" + cursor + ", serverFromSeq=" + resp.fromSeq);
                    return;
                }
                if (resp.fromSeq != cursor) {
                    state.fail("StressMqValidator fromSeq mismatch, queue=" + queue.queueId
                            + ", expected=" + cursor + ", actual=" + resp.fromSeq);
                    return;
                }
                int recordCount = resp.records == null ? 0 : resp.records.size();
                if (resp.count != recordCount) {
                    state.fail("StressMqValidator count mismatch, queue=" + queue.queueId
                            + ", count=" + resp.count + ", records=" + recordCount);
                    return;
                }
                if (resp.count == 0) {
                    Thread.sleep(10);
                    continue;
                }
                if (resp.maxSeq < cursor + resp.count - 1) {
                    state.fail("StressMqValidator maxSeq too small, queue=" + queue.queueId
                            + ", maxSeq=" + resp.maxSeq + ", cursor=" + cursor + ", count=" + resp.count);
                    return;
                }
                for (int i = 0; i < resp.count; i++) {
                    DtMsg record = resp.records.get(i);
                    if (record.queueId != queue.queueId) {
                        state.fail("StressMqValidator record queueId mismatch, expected=" + queue.queueId
                                + ", actual=" + record.queueId);
                        return;
                    }
                    if (record.seq != cursor + i) {
                        state.fail("StressMqValidator record seq mismatch, queue=" + queue.queueId
                                + ", expected=" + (cursor + i) + ", actual=" + record.seq);
                        return;
                    }
                    long businessSeq = verifyContent(queue.queueId, record);
                    if (businessSeq < 0) {
                        return;
                    }
                    if (!handleVerified(queue, businessSeq)) {
                        return;
                    }
                }
                queue.cursor = cursor + resp.count;
            }
        } catch (InterruptedException e) {
            log.debug("MqConsumer-{} interrupted", queue.queueId);
        } catch (Throwable e) {
            state.fail("StressMqValidator consumer failed, queue=" + queue.queueId, e);
        }
    }

    private boolean handleVerified(QueueModel queue, long businessSeq) {
        String problem = null;
        synchronized (queue) {
            if (businessSeq <= queue.lastSeenBusinessSeq) {
                problem = "duplicate or out-of-order MQ business seq " + businessSeq + ", lastSeen="
                        + queue.lastSeenBusinessSeq + ", queue=" + queue.queueId;
            } else if (businessSeq >= queue.attemptedCount) {
                problem = "unknown MQ business seq " + businessSeq + ", attemptedCount="
                        + queue.attemptedCount + ", queue=" + queue.queueId;
            } else {
                Long head = queue.confirmedUnverified.peekFirst();
                if (head != null && head < businessSeq) {
                    problem = "confirmed MQ message missing before business seq " + businessSeq + ", waiting="
                            + head + ", queue=" + queue.queueId;
                } else {
                    if (head != null && head == businessSeq) {
                        queue.confirmedUnverified.removeFirst();
                        stats.mqConfirmed.increment();
                    } else if (queue.inFlightSeq == businessSeq) {
                        queue.inFlightObserved = true;
                    } else {
                        queue.uncertainObserved++;
                        stats.mqUncertainObserved.incrementAndGet();
                    }
                    queue.lastSeenBusinessSeq = businessSeq;
                    stats.mqVerify.increment();
                }
            }
        }
        if (problem != null) {
            state.fail("StressMqValidator " + problem);
            return false;
        }
        return true;
    }

    private long verifyContent(long expectedQueueId, DtMsg record) {
        if (record.queueId != expectedQueueId) {
            state.fail("StressMqValidator message queueId mismatch, queue=" + expectedQueueId);
            return -1;
        }
        if (record.header == null || record.header.length != HEADER_SIZE) {
            state.fail("StressMqValidator invalid header length, queue=" + expectedQueueId
                    + ", length=" + (record.header == null ? -1 : record.header.length));
            return -1;
        }
        ByteBuffer header = ByteBuffer.wrap(record.header);
        int magic = header.getInt();
        int version = header.getInt();
        long messageSeed = header.getLong();
        long messageQueueId = header.getLong();
        long businessSeq = header.getLong();
        int bodyLength = header.getInt();
        if (magic != MAGIC || version != VERSION) {
            state.fail("StressMqValidator invalid message magic/version, queue=" + expectedQueueId);
            return -1;
        }
        if (messageSeed != seed || messageQueueId != expectedQueueId || businessSeq < 0) {
            state.fail("StressMqValidator message id mismatch, queue=" + expectedQueueId
                    + ", seed=" + messageSeed + ", queueInHeader=" + messageQueueId
                    + ", businessSeq=" + businessSeq);
            return -1;
        }
        if (record.body == null || record.body.length != bodyLength
                || bodyLength != bodyLength(businessSeq)) {
            state.fail("StressMqValidator message body length mismatch, queue=" + expectedQueueId
                    + ", businessSeq=" + businessSeq + ", expected=" + bodyLength(businessSeq)
                    + ", actual=" + (record.body == null ? -1 : record.body.length));
            return -1;
        }
        byte[] expectedBody = makeBody(expectedQueueId, businessSeq, bodyLength);
        if (!Arrays.equals(expectedBody, record.body)) {
            state.fail("StressMqValidator message body mismatch, queue=" + expectedQueueId
                    + ", businessSeq=" + businessSeq);
            return -1;
        }
        return businessSeq;
    }

    private DtMsg createMessage(long queueId, long businessSeq) {
        int bodyLength = bodyLength(businessSeq);
        byte[] body = makeBody(queueId, businessSeq, bodyLength);
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        header.putInt(MAGIC);
        header.putInt(VERSION);
        header.putLong(seed);
        header.putLong(queueId);
        header.putLong(businessSeq);
        header.putInt(bodyLength);
        return new DtMsg(queueId, header.array(), body);
    }

    private static int bodyLength(long businessSeq) {
        return 64 + (int) Math.floorMod(businessSeq, 1024);
    }

    private byte[] makeBody(long queueId, long businessSeq, int length) {
        byte[] body = new byte[length];
        long x = seed * 0x9E3779B97F4A7C15L + queueId * 0xC2B2AE3D27D4EB4FL
                + businessSeq * 0x165667B19E3779F9L;
        if (x == 0) {
            x = 0x9E3779B97F4A7C15L;
        }
        for (int i = 0; i < length; i++) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
            body[i] = (byte) x;
        }
        return body;
    }

    private void waitForProducers() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(PRODUCER_JOIN_TIMEOUT_SECONDS));
        for (Thread producer : producers) {
            joinUninterruptibly(producer, Math.max(0, deadline - System.nanoTime()));
            if (producer.isAlive()) {
                producer.interrupt();
                joinUninterruptibly(producer, TimeUnit.SECONDS.toNanos(Tick.tick(5)));
                if (producer.isAlive()) {
                    state.fail("MQ producer did not stop: " + producer.getName());
                }
            }
        }
    }

    private void waitForConfirmedDrain() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(DRAIN_TIMEOUT_SECONDS));
        while (!state.isFailed()) {
            boolean drained = true;
            for (QueueModel queue : queues) {
                synchronized (queue) {
                    if (queue.inFlightSeq >= 0 || !queue.confirmedUnverified.isEmpty()) {
                        drained = false;
                        break;
                    }
                }
            }
            if (drained) {
                return;
            }
            if (System.nanoTime() - deadline >= 0) {
                state.fail("Confirmed MQ messages not visible within "
                        + Tick.tick(DRAIN_TIMEOUT_SECONDS) + "s after production stopped");
                return;
            }
            Thread.sleep(20);
        }
    }

    private void checkConfirmedCount() {
        long expected = confirmedSends.get();
        long actual = stats.mqConfirmed.get();
        if (expected != actual) {
            state.fail("Confirmed MQ messages not all verified, sent=" + expected + ", verified=" + actual);
        } else {
            log.info("All confirmed MQ messages verified, count={}, uncertainSent={}, uncertainObserved={}",
                    actual, stats.mqUncertainSent.get(), stats.mqUncertainObserved.get());
        }
    }

    private void joinThreads(List<Thread> threads, long timeoutNanos) {
        long deadline = System.nanoTime() + timeoutNanos;
        for (Thread thread : threads) {
            joinUninterruptibly(thread, Math.max(0, deadline - System.nanoTime()));
        }
        for (Thread thread : threads) {
            if (thread.isAlive()) {
                thread.interrupt();
            }
        }
        for (Thread thread : threads) {
            if (thread.isAlive()) {
                joinUninterruptibly(thread, TimeUnit.SECONDS.toNanos(Tick.tick(5)));
                if (thread.isAlive()) {
                    state.fail("MQ worker did not stop: " + thread.getName());
                }
            }
        }
    }

    private boolean joinUninterruptibly(Thread thread, long timeoutNanos) {
        if (!thread.isAlive()) {
            return true;
        }
        boolean interrupted = Thread.interrupted();
        long deadline = System.nanoTime() + timeoutNanos;
        try {
            while (thread.isAlive()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                try {
                    thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            return !thread.isAlive();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static final class QueueModel {
        final long queueId;
        volatile long cursor;
        long attemptedCount;
        long inFlightSeq = -1;
        boolean inFlightObserved;
        final ArrayDeque<Long> confirmedUnverified = new ArrayDeque<>();
        long lastSeenBusinessSeq = -1;
        long uncertainSent;
        long uncertainObserved;
        long sendBackoffMillis;
        boolean uncertainLogged;

        QueueModel(long queueId) {
            this.queueId = queueId;
        }
    }
}
