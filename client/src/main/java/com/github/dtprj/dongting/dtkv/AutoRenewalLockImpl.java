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
package com.github.dtprj.dongting.dtkv;

import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
class AutoRenewalLockImpl extends AbstractLifeCircle implements AutoRenewalLock {
    private static final DtLog log = DtLogs.getLogger(AutoRenewalLockImpl.class);
    private static final int MIN_LEASE_MILLIS = 1;

    private final long[] retryIntervals;
    private final long leaseMillis;
    private final AutoRenewalLockListener listener;
    private final DistributedLockImpl lock;
    private final LockManager lockManager;

    // Guarded by lock.opLock: the IO worker and shutdown fallback may run concurrently.
    private AutoRenewTask currentTask;

    AutoRenewalLockImpl(DistributedLockImpl lock, long leaseMillis, AutoRenewalLockListener listener) {
        if (leaseMillis <= MIN_LEASE_MILLIS) {
            throw new IllegalArgumentException("leaseMillis too small: " + leaseMillis);
        }
        DistributedLockImpl.checkLeaseMillis(leaseMillis);
        this.leaseMillis = leaseMillis;
        this.listener = listener;
        this.lock = lock;
        this.lockManager = lock.lockManager;
        this.retryIntervals = lockManager.kvClient.config.autoRenewalRetryMillis;
    }

    @Override
    protected void doStart() {
        lock.opLock.lock();
        try {
            lockManager.kvClient.checkStatus();
            log.info("start auto-renewal lock, groupId={}, key={}, leaseMillis={}",
                    lock.groupId, lock.key, leaseMillis);
            startTaskInLock();
        } finally {
            lock.opLock.unlock();
        }
    }

    private boolean isClosed() {
        return status >= STATUS_STOPPING || lockManager.kvClient.getStatus() >= STATUS_STOPPING;
    }

    void startTaskInLock() {
        if (isClosed() || lockManager.raftClient.getStatus() != STATUS_RUNNING) {
            return;
        }
        currentTask = new AutoRenewTask();
        lockManager.ioExecutor.execute(currentTask);
    }

    private final class AutoRenewTask implements Runnable {
        private int retryIndex;
        private Future<?> scheduleFuture;
        private boolean acquired;

        @Override
        public void run() {
            lock.opLock.lock();
            try {
                if (currentTask != this || isClosed()) {
                    return;
                }
                scheduleFuture = null;
                if (acquired && lock.getLeaseRestMillis() <= MIN_LEASE_MILLIS) {
                    // Wait for expiry to start a new task.
                    return;
                }
                lock.acquireOrRenewInLock(leaseMillis, acquired);
            } finally {
                lock.opLock.unlock();
            }
        }
    }

    void onResultInLock(Boolean result, Throwable ex) {
        AutoRenewTask task = currentTask;
        if (task == null || isClosed()) {
            return;
        }
        if (ex != null || Boolean.FALSE.equals(result)) {
            if (lockManager.raftClient.getStatus() != STATUS_RUNNING) {
                return;
            }
            if (ex == null) {
                // tryLock timed out without acquiring a lease.
                task.retryIndex = 0;
                lockManager.ioExecutor.execute(task);
                return;
            }
            long delay = retryIntervals[Math.min(task.retryIndex, retryIntervals.length - 1)];
            log.warn("{} failed, retry after {}ms, groupId={}, key={}, lockVersion={}",
                    task.acquired ? "renew" : "tryLock", delay, lock.groupId, lock.key, lock.lockVersion, ex);
            task.retryIndex++;
            task.scheduleFuture = lockManager.scheduleInIoThread(task, delay, TimeUnit.MILLISECONDS);
            return;
        }
        if (task.acquired && task.retryIndex > 0) {
            log.info("auto-renewal succeeded after retry, groupId={}, key={}", lock.groupId, lock.key);
        }
        task.retryIndex = 0;
        if (lock.getLeaseRestMillis() > MIN_LEASE_MILLIS) {
            task.scheduleFuture = lockManager.scheduleInIoThread(task, leaseMillis / 2, TimeUnit.MILLISECONDS);
            if (!task.acquired) {
                task.acquired = true;
                log.info("auto-renewal lock acquired, groupId={}, key={}", lock.groupId, lock.key);
                lock.fireCallbackTaskInLock(() -> listener.onAcquired(this));
            }
        }
    }

    void cancelTaskInLock() {
        AutoRenewTask task = currentTask;
        if (task == null) {
            return;
        }
        currentTask = null;
        if (task.scheduleFuture != null) {
            task.scheduleFuture.cancel(false);
        }
        if (task.acquired) {
            log.info("auto-renewal lock lost, groupId={}, key={}", lock.groupId, lock.key);
            lock.fireCallbackTaskInLock(() -> listener.onLost(this));
        }
    }

    @Override
    public boolean isHeldByCurrentClient() {
        return lock.isHeldByCurrentClient();
    }

    @Override
    public long getLeaseRestMillis() {
        return lock.getLeaseRestMillis();
    }

    @Override
    protected boolean shouldStopIfNotStarted() {
        return true;
    }

    @Override
    protected void doStop(DtTime timeout, boolean force) {
        log.info("stop auto-renewal lock, groupId={}, key={}", lock.groupId, lock.key);
        lockManager.removeLock(lock);
    }
}
