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
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
class AutoRenewalLockImpl extends AbstractLifeCircle implements AutoRenewalLock {
    private static final DtLog lockLog = DtLogs.getLogger(AutoRenewalLockImpl.class);
    private static final int MIN_LEASE_MILLIS = 1;

    private final long[] retryIntervals;
    private final long leaseMillis;
    private final AutoRenewalLockListener listener;
    private final DistributedLockImpl lock;
    private final LockManager lockManager;

    // IO thread only. Expiry replaces the task, invalidating queued retries and RPC callbacks.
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
        if (lockManager.kvClient.getStatus() != STATUS_RUNNING) {
            throw new IllegalStateException("KvClient is not running");
        }
        lockManager.ioExecutor.execute(this::startTask);
    }

    private boolean isClosed() {
        return status >= STATUS_STOPPING || lockManager.kvClient.getStatus() >= STATUS_STOPPING;
    }

    private void startTask() {
        if (isClosed()) {
            return;
        }
        currentTask = new AutoRenewTask();
        currentTask.run();
    }

    private final class AutoRenewTask implements Runnable, FutureCallback<Boolean> {
        private int retryIndex;
        private Future<?> scheduleFuture;
        private boolean acquired;

        @Override
        public void run() {
            if (currentTask != this || isClosed()) {
                return;
            }
            scheduleFuture = null;
            if (acquired && lock.getLeaseRestMillis() <= MIN_LEASE_MILLIS) {
                // Wait for expiry to start a new task.
                return;
            }
            lock.acquireOrRenew(leaseMillis, acquired, this);
        }

        @Override
        public void call(Boolean result, Throwable ex) {
            if (currentTask != this || isClosed()) {
                return;
            }
            if (ex != null) {
                if (lockManager.raftClient.getStatus() != STATUS_RUNNING) {
                    return;
                }
                long delay = retryIntervals[Math.min(retryIndex, retryIntervals.length - 1)];
                lockLog.warn("{} failed, retry after {}ms. key={}, groupId={}, retryIndex={}",
                        acquired ? "updateLease" : "tryLock", delay, lock.key, lock.groupId, retryIndex, ex);
                retryIndex++;
                scheduleFuture = lockManager.scheduleInIoThread(this, delay, TimeUnit.MILLISECONDS);
                return;
            }
            retryIndex = 0;
            if (Boolean.FALSE.equals(result)) {
                // tryLock timed out without acquiring a lease.
                run();
            } else if (lock.getLeaseRestMillis() > MIN_LEASE_MILLIS) {
                scheduleFuture = lockManager.scheduleInIoThread(this, leaseMillis / 2, TimeUnit.MILLISECONDS);
                if (!acquired) {
                    acquired = true;
                    lockLog.info("get lock: {}", lock.key);
                    lock.fireCallbackTask(() -> listener.onAcquired(AutoRenewalLockImpl.this));
                }
            }
        }
    }

    void onExpire() {
        cancelTask();
        startTask();
    }

    void cancelTask() {
        AutoRenewTask task = currentTask;
        if (task == null) {
            return;
        }
        currentTask = null;
        if (task.scheduleFuture != null) {
            task.scheduleFuture.cancel(false);
        }
        if (task.acquired) {
            lockLog.info("lost lock: {}", lock.key);
            lock.fireCallbackTask(() -> listener.onLost(this));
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
    protected void doStop(DtTime timeout, boolean force) {
        lockManager.removeLock(lock);
    }
}
