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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.AutoRenewalLock;
import com.github.dtprj.dongting.dtkv.AutoRenewalLockListener;
import com.github.dtprj.dongting.dtkv.DistributedLock;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.test.Tick;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.github.dtprj.dongting.it.support.StressAdvancedValidator.clearResidualLock;

/**
 * Validator for distributed lock exclusivity.
 * Manual locks and auto-renewal locks are counted separately; auto-renewal is only counted after the lock
 * has been held longer than one lease, which proves that a renewal happened.
 *
 * @author huangli
 */
public class StressLockValidator implements Runnable {
    private static final DtLog log = DtLogs.getLogger(StressLockValidator.class);
    public static final String PREFIX = "StressIT_Lock";
    private static final long CLIENT_UUID_MOST = 234324325663423L;

    public static UUID clientUuid(int validatorId, int index) {
        return new UUID(CLIENT_UUID_MOST, validatorId * 10L + index);
    }

    private final int groupId;
    private final int validatorId;
    private final long manualLeaseMillis;
    private final long autoRenewalLeaseMillis;
    private final StressState state;
    private final StressStats stats;

    private final KvClient client1;
    private final KvClient client2;

    private final AutoLockThread autoLockThread1;
    private final AutoLockThread autoLockThread2;
    private final Thread thread1;
    private final Thread thread2;

    private final AutoRenewalLock autoLock1;
    private final AutoRenewalLock autoLock2;
    private final DistributedLock lock1;
    private final DistributedLock lock2;

    public StressLockValidator(int groupId, int validatorId,
                               long manualLeaseMillis, long autoRenewalLeaseMillis,
                               KvClient client1, KvClient client2, StressState state) {
        this.groupId = groupId;
        this.validatorId = validatorId;
        this.manualLeaseMillis = manualLeaseMillis;
        this.autoRenewalLeaseMillis = autoRenewalLeaseMillis;
        this.state = state;
        this.stats = state.getStats();

        UUID uuid1 = clientUuid(validatorId, 1);
        UUID uuid2 = clientUuid(validatorId, 2);
        this.client1 = client1;
        this.client2 = client2;

        client1.mkdir(groupId, PREFIX.getBytes());
        byte[] autoRenewalKey = key("autoRenewalLock").getBytes();
        byte[] lockKey = key("generalLock").getBytes();
        clearResidualLock(client1, groupId, autoRenewalKey, uuid1);
        clearResidualLock(client2, groupId, autoRenewalKey, uuid2);
        clearResidualLock(client1, groupId, lockKey, uuid1);
        clearResidualLock(client2, groupId, lockKey, uuid2);

        autoLockThread1 = new AutoLockThread("auto-" + validatorId + "-1", client1);
        autoLockThread2 = new AutoLockThread("auto-" + validatorId + "-2", client2);
        autoLock1 = client1.createAutoRenewalLock(groupId, autoRenewalKey, autoRenewalLeaseMillis, autoLockThread1);
        autoLock2 = client2.createAutoRenewalLock(groupId, autoRenewalKey, autoRenewalLeaseMillis, autoLockThread2);
        autoLockThread1.myLock = autoLock1;
        autoLockThread1.otherLock = autoLock2;
        autoLockThread2.myLock = autoLock2;
        autoLockThread2.otherLock = autoLock1;

        lock1 = client1.createLock(groupId, lockKey);
        lock2 = client2.createLock(groupId, lockKey);

        thread1 = new Thread(() -> runValidator(lock1, lock2, client1), "manual-lock-" + validatorId + "-1");
        thread2 = new Thread(() -> runValidator(lock2, lock1, client2), "manual-lock-" + validatorId + "-2");
    }

    @Override
    public void run() {
        try {
            log.info("LockExclusivityValidator {} started", validatorId);
            thread1.start();
            thread2.start();
            autoLock1.start();
            autoLock2.start();
            autoLockThread1.start();
            autoLockThread2.start();
            while (!state.isStopRequested()) {
                Thread.sleep(100);
            }
        } catch (InterruptedException e) {
            log.debug("LockExclusivityValidator interrupted");
        } catch (Throwable e) {
            state.fail("LockExclusivityValidator-" + validatorId + " failed", e);
        } finally {
            joinThread(thread1);
            joinThread(thread2);
            joinThread(autoLockThread1);
            joinThread(autoLockThread2);

            cleanup("lock1", lock1::close);
            cleanup("lock2", lock2::close);
            cleanup("autoLock1", () -> autoLock1.stop(new DtTime(Tick.tick(5), TimeUnit.SECONDS)));
            cleanup("autoLock2", () -> autoLock2.stop(new DtTime(Tick.tick(5), TimeUnit.SECONDS)));
            log.info("LockExclusivityValidator {} stopped", validatorId);
        }
    }

    private void joinThread(Thread thread) {
        if (thread == null || !thread.isAlive()) {
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(10));
        boolean interrupted = false;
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
        if (thread.isAlive()) {
            thread.interrupt();
            long interruptDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(5));
            while (thread.isAlive() && System.nanoTime() - interruptDeadline < 0) {
                try {
                    thread.join(100);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (thread.isAlive()) {
                state.fail("LockExclusivityValidator-" + validatorId + " worker did not stop: " + thread.getName());
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void cleanup(String name, Runnable action) {
        try {
            action.run();
        } catch (Throwable e) {
            state.fail("LockExclusivityValidator-" + validatorId + " cleanup failed: " + name, e);
        }
    }

    private void runValidator(DistributedLock myLock, DistributedLock otherLock, KvClient myClient) {
        long waitMillis = Math.min(manualLeaseMillis, Tick.tick(5000L));
        try {
            while (!state.isStopRequested()) {
                boolean locked;
                if (myLock.isHeldByCurrentClient()) {
                    locked = true;
                } else {
                    try {
                        locked = myLock.tryLock(manualLeaseMillis, waitMillis);
                    } catch (Exception e) {
                        if (state.handleTransient("LockExclusivityValidator manual tryLock", groupId, e)) {
                            Thread.sleep(500);
                            continue;
                        }
                        return;
                    }
                }
                if (locked) {
                    try {
                        runCheckOnce("lockTestKey", stats.manualLockVerify, myClient, myLock::isHeldByCurrentClient,
                                otherLock::isHeldByCurrentClient);
                    } finally {
                        try {
                            myLock.unlock();
                        } catch (Exception e) {
                            if (state.handleTransient("LockExclusivityValidator manual unlock", groupId, e,
                                    KvCodes.NOT_OWNER)) {
                                Thread.sleep(500);
                            }
                        }
                    }
                }
            }
        } catch (InterruptedException e) {
            log.debug("LockExclusivityValidator manual worker interrupted");
        } catch (Throwable e) {
            state.fail("LockExclusivityValidator-" + validatorId + " manual worker failed", e);
        }
    }

    private class AutoLockThread extends Thread implements AutoRenewalLockListener {
        private final KvClient myClient;
        private AutoRenewalLock myLock;
        private AutoRenewalLock otherLock;
        private final Semaphore acquired = new Semaphore(0);
        private volatile long acquiredNanos;
        private long lastRenewalMark;

        private AutoLockThread(String name, KvClient myClient) {
            super("auto-renewal-" + name);
            this.myClient = myClient;
        }

        @Override
        public void onAcquired(AutoRenewalLock lock) {
            log.info("auto lock acquired: {}", lock);
            acquiredNanos = System.nanoTime();
            acquired.release();
        }

        @Override
        public void onLost(AutoRenewalLock lock) {
            log.info("auto lock lost: {}", lock);
        }

        @Override
        public void run() {
            try {
                while (!state.isStopRequested()) {
                    if (!acquired.tryAcquire(200, TimeUnit.MILLISECONDS)) {
                        continue;
                    }
                    long acquireTime = acquiredNanos;
                    while (!state.isStopRequested() && myLock.isHeldByCurrentClient()) {
                        boolean verified = runCheckOnce("autoLockTestKey", stats.autoLockVerify, myClient,
                                myLock::isHeldByCurrentClient, otherLock::isHeldByCurrentClient);
                        if (verified && System.nanoTime() - acquireTime
                                > TimeUnit.MILLISECONDS.toNanos(autoRenewalLeaseMillis) && lastRenewalMark != acquireTime) {
                            lastRenewalMark = acquireTime;
                            stats.autoRenewal.increment();
                        }
                    }
                }
            } catch (InterruptedException e) {
                log.debug("AutoLockThread interrupted");
            } catch (Throwable e) {
                state.fail("LockExclusivityValidator-" + validatorId + " auto worker failed", e);
            }
        }
    }

    private boolean runCheckOnce(String key, StressStats.Counter verifyCount, KvClient client,
                                 Supplier<Boolean> heldBySelf, Supplier<Boolean> heldByOther) throws InterruptedException {
        byte[] keyBytes = key(key).getBytes(StandardCharsets.UTF_8);

        KvNode n;
        try {
            n = client.get(groupId, keyBytes);
        } catch (Exception e) {
            if (state.handleTransient("LockExclusivityValidator get", groupId, e)) {
                Thread.sleep(500);
            }
            return false;
        }
        ByteBuffer buf = ByteBuffer.allocate(8);
        long oldValue;
        if (n != null) {
            if (n.data == null || n.data.length != 8) {
                state.fail("LockExclusivityValidator invalid data length: "
                        + (n.data == null ? 0 : n.data.length));
                return false;
            }
            buf.put(n.data);
            buf.flip();
            oldValue = buf.getLong();
        } else {
            oldValue = 0;
        }
        buf.clear();
        buf.putLong(oldValue + 1);
        if (!heldBySelf.get()) {
            return false;
        }
        try {
            client.put(groupId, keyBytes, buf.array());
        } catch (Exception e) {
            if (state.handleTransient("LockExclusivityValidator put", groupId, e)) {
                Thread.sleep(500);
            }
            return false;
        }
        if (ThreadLocalRandom.current().nextBoolean()) {
            Thread.sleep(ThreadLocalRandom.current().nextInt(Tick.tick(1000)));
        }
        if (!heldBySelf.get()) {
            return false;
        }
        try {
            n = client.get(groupId, keyBytes);
        } catch (Exception e) {
            if (state.handleTransient("LockExclusivityValidator get", groupId, e)) {
                Thread.sleep(500);
            }
            return false;
        }
        if (n == null) {
            state.fail("LockExclusivityValidator can't get node written before, group=" + groupId
                    + ", key=" + key);
            return false;
        }
        if (n.data == null || n.data.length != 8) {
            state.fail("LockExclusivityValidator invalid data length: "
                    + (n.data == null ? 0 : n.data.length));
            return false;
        }
        buf.clear();
        buf.put(n.data);
        buf.flip();
        long v = buf.getLong();
        if (v != oldValue + 1) {
            if (heldBySelf.get()) {
                state.fail("LockExclusivityValidator lock held by self, but value not match. group=" + groupId
                        + ", key=" + key + ", heldByOther=" + heldByOther.get()
                        + ", oldValue=" + oldValue + ", value=" + v);
            } else if (heldByOther.get()) {
                log.info("lock held by other client, group={}, key={}", groupId, key);
            }
            return false;
        }
        verifyCount.increment();
        return true;
    }

    private String key(String k) {
        return PREFIX + "." + k + validatorId;
    }
}
