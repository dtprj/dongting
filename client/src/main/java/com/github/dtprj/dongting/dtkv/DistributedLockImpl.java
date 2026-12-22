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

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtBugException;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutBeforeSendException;
import com.github.dtprj.dongting.net.ReadPacket;
import com.github.dtprj.dongting.net.RpcCallback;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftClient;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * @author huangli
 */
public class DistributedLockImpl implements DistributedLock {
    private static final DtLog log = DtLogs.getLogger(DistributedLockImpl.class);

    // Lock states
    private static final int STATE_NOT_LOCKED = 0;  // not holding lock
    private static final int STATE_LOCKED = 1;      // confirmed holding lock
    private static final int STATE_UNKNOWN = 2;     // uncertain state (network issue, etc.)
    private static final int STATE_CLOSED = 3;      // lock instance closed
    private static final int STATE_ACCEPTED = 4;    // accepted by the server, not held locally

    private final Runnable expireListener;
    AutoRenewalLockImpl autoRenewal;
    final LockManager lockManager;
    final int groupId;
    final ByteArray key;
    final ReentrantLock opLock = new ReentrantLock();

    // The version and lease duration are fixed for each acquisition.
    long lockVersion;
    private long leaseNanos;
    private int expireTaskId;

    // Current lock state
    private int state = STATE_NOT_LOCKED;
    private volatile long leaseEndNanos;
    private long newLeaseEndNanos;

    private Op currentOp;
    // The latest acquisition RPC can outlive its caller's wait.
    private Op tryLockRpc;
    // The timed-out tryLock Op for late grant push.
    private Op timedOutOp;

    private Future<?> expireTask;

    private ArrayDeque<Runnable> sequentialTasks;
    private boolean running;

    private final Runnable sequentialRunnable = this::runCallback;

    protected DistributedLockImpl(LockManager lockManager, int groupId, ByteArray key, Runnable expireListener) {
        this.lockManager = lockManager;
        this.groupId = groupId;
        this.key = key;
        this.expireListener = expireListener;

        resetLeaseEndNanos();
    }

    void fireCallbackTaskInLock(Runnable task) {
        if (sequentialTasks == null) {
            sequentialTasks = new ArrayDeque<>(4);
        }
        sequentialTasks.addLast(task);
        if (!running) {
            running = true;
            lockManager.raftClient.executeInBizExecutor(sequentialRunnable);
        }
    }

    private void runCallback() {
        while (true) {
            Runnable r;
            opLock.lock();
            try {
                r = sequentialTasks.pollFirst();
                if (r == null) {
                    running = false;
                    return;
                }
            } finally {
                opLock.unlock();
            }
            try {
                r.run();
            } catch (Throwable e) {
                log.error("lock callback error, groupId={}, key={}", groupId, key, e);
            }
        }
    }

    private void resetLeaseEndNanos() {
        long now = System.nanoTime();
        this.leaseEndNanos = now - 10_000_000_000L;
        this.newLeaseEndNanos = leaseEndNanos;
    }

    private class Op implements RpcCallback<Void>, Runnable {
        private CallbackFuture<Boolean> waiter;
        private FutureCallback<?> callback;
        private final long tryLockTimeoutMillis;
        private final long waitDeadlineNanos;
        private final long leaseMillis;
        private Future<?> tryLockTimeoutTask;
        // Lock version of this timed-out Op, or 0 if not timed out.
        private long timedOutVersion;

        private final int opType;
        private static final int OP_TYPE_TRY_LOCK = 1;
        private static final int OP_TYPE_UNLOCK = 2;
        private static final int OP_TYPE_RENEW = 3;

        private boolean finish;
        private Boolean opResult;
        private Throwable opEx;

        private boolean force;

        Op(int opType) {
            this(opType, 0, 0);
        }

        Op(int opType, long leaseMillis, long tryLockTimeoutMillis) {
            this.tryLockTimeoutMillis = tryLockTimeoutMillis;
            this.waitDeadlineNanos = tryLockTimeoutMillis > 0
                    ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(tryLockTimeoutMillis) : 0;
            this.leaseMillis = leaseMillis;
            this.opType = opType;
        }

        Boolean executeSync() {
            waiter = new CallbackFuture<>();
            start();
            return getFuture(waiter);
        }

        void executeAsync(FutureCallback<?> callback) {
            this.callback = callback;
            start();
        }

        private void start() {
            opLock.lock();
            try {
                startInLock();
            } finally {
                opLock.unlock();
            }
        }

        private void startInLock() {
            try {
                if (state == STATE_CLOSED) {
                    throw new IllegalStateException("lock is closed");
                }
                if (opType == OP_TYPE_TRY_LOCK) {
                    tryLock0(this);
                } else if (opType == OP_TYPE_UNLOCK) {
                    unlock0(this);
                } else {
                    renew0(this);
                }
            } catch (Throwable e) {
                if (tryLockRpc == this) {
                    tryLockRpc = null;
                }
                failInLock(e);
            }
        }

        private String opTypeStr() {
            return opType == OP_TYPE_TRY_LOCK ? "tryLock" : opType == OP_TYPE_UNLOCK ? "unlock" : "renew";
        }

        private void failInLock(Throwable ex) {
            if (currentOp == this && autoRenewal == null) {
                log.error("{} failed, groupId={}, key={}, lockVersion={}", opTypeStr(), groupId, key, lockVersion, ex);
            }
            markFinishInLock(null, ex);
        }

        private void markFinishInLock(Boolean result, Throwable ex) {
            if (finish) {
                BugLog.log("already finished");
                return;
            }
            finish = true;
            if (currentOp == this) {
                currentOp = null;
            }
            if (tryLockTimeoutTask != null) {
                tryLockTimeoutTask.cancel(false);
                tryLockTimeoutTask = null;
            }

            if (waiter != null) {
                waiter.call(result, ex);
            } else if (autoRenewal != null) {
                autoRenewal.onResultInLock(result, ex);
            } else if (callback != null) {
                opResult = result;
                opEx = ex;
                fireCallbackTaskInLock(this);
            }
        }

        private void onTryLockTimeout() {
            opLock.lock();
            try {
                if (finish) {
                    return;
                }
                finishTimeoutInLock();
            } catch (Exception e) {
                BugLog.log(e);
            } finally {
                opLock.unlock();
            }
        }

        private void finishTimeoutInLock() {
            timedOutVersion = lockVersion;
            timedOutOp = this;
            markFinishInLock(Boolean.FALSE, null);
            if (tryLockTimeoutMillis > 0) {
                log.info("tryLock timed out, groupId={}, key={}, lockVersion={}, waitTimeoutMillis={}",
                        groupId, key, timedOutVersion, tryLockTimeoutMillis);
            }
        }

        private void clearTimeout() {
            timedOutVersion = 0;
            if (timedOutOp == this) {
                timedOutOp = null;
            }
        }

        private void onLateResult(boolean acquired, boolean queued, Throwable ex) {
            if (timedOutVersion == lockVersion && ex == null) {
                state = queued ? STATE_ACCEPTED : STATE_NOT_LOCKED;
            }
            if (queued) {
                log.warn("late tryLock reply, keep queue entry for a possible grant, groupId={}, key={}, lockVersion={}",
                        groupId, key, timedOutVersion);
                return;
            }
            long version = timedOutVersion;
            clearTimeout();
            if (acquired) {
                log.warn("late lock grant, attempt best-effort unlock, groupId={}, key={}, lockVersion={}, "
                                + "currentVersion={}, waitTimeoutMillis={}, leaseMillis={}",
                        groupId, key, version, lockVersion, tryLockTimeoutMillis, leaseMillis);
                sendUnlock(null, version);
            } else if (ex != null) {
                log.warn("tryLock failed after timeout, skip unlock, groupId={}, key={}, lockVersion={}",
                        groupId, key, version, ex);
            }
        }

        @Override
        public void run() {
            FutureCallback<?> callback = this.callback;
            this.callback = null;
            if (opResult == null) {
                FutureCallback.callResult(callback, null, opEx);
            } else {
                //noinspection unchecked
                FutureCallback.callSuccess((FutureCallback<Boolean>) callback, opResult);
            }
        }

        @Override
        public void call(ReadPacket<Void> p, Throwable ex) {
            opLock.lock();
            try {
                if (opType == OP_TYPE_TRY_LOCK) {
                    // Handle current RPC or late result of this timed-out Op.
                    if (tryLockRpc == this || timedOutVersion != 0) {
                        onTryLockResult(ex == null ? p.bizCode : KvCodes.ERROR, 0, ex);
                    }
                    return;
                }
                if (finish) {
                    return;
                }
                if (state == STATE_CLOSED) {
                    // we check finish flag first, so this should not happen
                    markFinishInLock(null, new DtBugException("lock is closed"));
                } else if (ex != null) {
                    failInLock(ex);
                } else {
                    int bizCode = p.bizCode;
                    if (currentOp != this) {
                        // we check finish flag first, so this should not happen
                        markFinishInLock(null, new DtBugException("currentOp mismatch"));
                    } else if (opType == OP_TYPE_UNLOCK) {
                        if (bizCode == KvCodes.SUCCESS || bizCode == KvCodes.LOCK_BY_OTHER
                                || bizCode == KvCodes.NOT_FOUND || bizCode == KvCodes.NOT_OWNER) {
                            state = STATE_NOT_LOCKED;
                            logUnlockResult(lockVersion, bizCode);
                            markFinishInLock(null, null);
                        } else {
                            failInLock(new KvException(bizCode));
                        }
                    } else {
                        long now = System.nanoTime();
                        if (state != STATE_LOCKED || leaseEndNanos - now <= 0) {
                            failInLock(new NetException("not held by current client"));
                        } else if (bizCode == KvCodes.SUCCESS) {
                            applyNewLease(now);
                            if (autoRenewal == null) {
                                log.info("lock renewed, groupId={}, key={}, leaseMillis={}",
                                        groupId, key, TimeUnit.NANOSECONDS.toMillis(leaseNanos));
                            }
                            markFinishInLock(null, null);
                        } else {
                            failInLock(new KvException(bizCode));
                        }
                    }
                }
            } catch (Throwable e) {
                log.error("unexpected {} error, groupId={}, key={}", opTypeStr(), groupId, key, e);
                if (!finish) {
                    markFinishInLock(null, e);
                }
            } finally {
                opLock.unlock();
            }
        }

        private void onTryLockResult(int bizCode, long serverSideWaitNanos, Throwable ex) {
            if (tryLockRpc == this) {
                tryLockRpc = null;
            }
            boolean acquired = bizCode == KvCodes.SUCCESS || bizCode == KvCodes.LOCK_BY_SELF;
            boolean queued = bizCode == KvCodes.LOCK_BY_OTHER && tryLockTimeoutMillis > 0;
            long now = System.nanoTime();
            boolean waitExpired = tryLockTimeoutMillis > 0 && waitDeadlineNanos - now <= 0;
            boolean expiredBeforeSend = waitExpired && ex instanceof NetTimeoutBeforeSendException;
            if (expiredBeforeSend) {
                log.warn("tryLock timed out before send, skip unlock, groupId={}, key={}", groupId, key);
                ex = null;
            }
            // Check wait and lease timeouts, including server queue time.
            if (!finish && (waitExpired || acquired && newLeaseEndNanos + serverSideWaitNanos - now <= 0)) {
                finishTimeoutInLock();
            }
            if (timedOutVersion != 0) {
                onLateResult(acquired, queued, ex);
                return;
            }
            if (state != STATE_CLOSED && ex == null) {
                state = acquired || queued ? STATE_ACCEPTED : STATE_NOT_LOCKED;
            }
            if (state == STATE_CLOSED || isUnlocking()) {
                if (acquired || queued) {
                    log.warn("tryLock confirmed after cancellation, send unlock, groupId={}, key={}, "
                            + "lockVersion={}, code={}", groupId, key, lockVersion, KvCodes.toStr(bizCode));
                    sendUnlock(currentOp, lockVersion);
                } else {
                    if (ex != null) {
                        log.warn("tryLock failed after cancellation, skip unlock, groupId={}, key={}",
                                groupId, key, ex);
                    } else if (!expiredBeforeSend) {
                        log.info("tryLock not accepted, skip unlock, groupId={}, key={}, code={}",
                                groupId, key, KvCodes.toStr(bizCode));
                    }
                    if (currentOp != null) {
                        currentOp.markFinishInLock(null, ex);
                    }
                }
                return;
            }
            if (queued) {
                log.info("tryLock queued, groupId={}, key={}, waitTimeoutMillis={}",
                        groupId, key, tryLockTimeoutMillis);
                return;
            }
            if (ex != null) {
                failInLock(ex);
            } else if (acquired) {
                onAcquired(bizCode, serverSideWaitNanos, now);
            } else if (bizCode == KvCodes.LOCK_BY_OTHER) {
                log.info("tryLock: lock held by another client, groupId={}, key={}", groupId, key);
                markFinishInLock(Boolean.FALSE, null);
            } else {
                failInLock(new KvException(bizCode));
            }
        }

        private void onAcquired(int bizCode, long serverSideWaitNanos, long now) {
            newLeaseEndNanos += serverSideWaitNanos;
            state = STATE_LOCKED;
            if (expireTask != null) {
                BugLog.log("expireTask already exists, key: {}", key);
            }
            applyNewLease(now);
            log.info("lock acquired, groupId={}, key={}, leaseMillis={}, serverSideWaitMillis={}, "
                            + "autoRenewal={}, code={}",
                    groupId, key, leaseMillis, TimeUnit.NANOSECONDS.toMillis(serverSideWaitNanos),
                    autoRenewal != null, KvCodes.toStr(bizCode));
            markFinishInLock(Boolean.TRUE, null);
        }
    }

    @Override
    public boolean tryLock(long leaseMillis, long waitLockTimeoutMillis) throws KvException, NetException {
        return newTryLockOp(leaseMillis, waitLockTimeoutMillis).executeSync();
    }

    private Boolean getFuture(CallbackFuture<Boolean> f) throws KvException, NetException {
        try {
            return f.get();
        } catch (InterruptedException e) {
            DtUtil.restoreInterruptStatus();
            throw new NetException("interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof KvException) {
                throw new KvException(((KvException) cause).getCode(), e);
            } else if (cause instanceof IllegalStateException) {
                throw new IllegalStateException(e);
            } else {
                throw new NetException(cause);
            }
        }
    }

    @Override
    public void tryLock(long leaseMillis, long waitLockTimeoutMillis, FutureCallback<Boolean> callback) {
        newTryLockOp(leaseMillis, waitLockTimeoutMillis).executeAsync(callback);
    }

    void acquireOrRenewInLock(long leaseMillis, boolean acquired) {
        Op op = acquired ? new Op(Op.OP_TYPE_RENEW)
                : new Op(Op.OP_TYPE_TRY_LOCK, leaseMillis, leaseMillis);
        op.startInLock();
    }

    private Op newTryLockOp(long leaseMillis, long waitLockTimeoutMillis) {
        DtUtil.checkNotNegative(waitLockTimeoutMillis, "waitLockTimeoutMillis");
        checkLeaseMillis(leaseMillis);
        if (waitLockTimeoutMillis > leaseMillis) {
            throw new IllegalArgumentException("waitLockTimeoutMillis must be less than or equal to leaseMillis");
        }
        return new Op(Op.OP_TYPE_TRY_LOCK, leaseMillis, waitLockTimeoutMillis);
    }

    private void tryLock0(Op op) {
        if (state == STATE_LOCKED) {
            throw new IllegalStateException("already locked by current client");
        }
        if (currentOp != null) {
            throw new IllegalStateException(currentOp.opTypeStr() + " operation in progress");
        }
        long now = System.nanoTime();
        long waitLockTimeoutMillis = op.tryLockTimeoutMillis;
        if (waitLockTimeoutMillis > 0 && op.waitDeadlineNanos - now <= 0) {
            log.warn("tryLock timed out before starting, groupId={}, key={}, waitTimeoutMillis={}",
                    groupId, key, waitLockTimeoutMillis);
            op.markFinishInLock(Boolean.FALSE, null);
            return;
        }
        lockVersion = lockManager.nextLockVersion();
        leaseNanos = TimeUnit.MILLISECONDS.toNanos(op.leaseMillis);
        newLeaseEndNanos = now + leaseNanos;
        currentOp = op;
        tryLockRpc = op;
        state = STATE_UNKNOWN;

        if (waitLockTimeoutMillis > 0) {
            op.tryLockTimeoutTask = lockManager.scheduleInIoThread(op::onTryLockTimeout,
                    op.waitDeadlineNanos - now, TimeUnit.NANOSECONDS);
        }

        byte[] value = ByteBuffer.allocate(16)
                .putLong(KvReq.OFFSET_LOCK_VERSION, lockVersion)
                .putLong(KvReq.OFFSET_LOCK_LEASE_MILLIS, op.leaseMillis).array();
        KvReq req = new KvReq(groupId, key.getData(), value, waitLockTimeoutMillis);
        WritePacket packet = waitLockTimeoutMillis > 0 ? new TryLockPacket(req, op.waitDeadlineNanos)
                : new EncodableBodyWritePacket(Commands.DTKV_TRY_LOCK, req);
        sendRpc(packet, op);
    }

    private static final class TryLockPacket extends EncodableBodyWritePacket {
        private final KvReq req;
        private final long deadlineNanos;

        TryLockPacket(KvReq req, long deadlineNanos) {
            super(Commands.DTKV_TRY_LOCK, req);
            this.req = req;
            this.deadlineNanos = deadlineNanos;
        }

        @Override
        protected boolean prepareForSend() {
            long rest = deadlineNanos - System.nanoTime();
            if (rest <= 0) {
                return false;
            }
            // Reserve up to 10 ms for notification, without turning a short wait into a zero-wait request.
            long millis = TimeUnit.NANOSECONDS.toMillis(rest);
            req.updateTtlMillis(Math.max(1, millis - Math.min(10, millis / 10)));
            resetBodySize();
            return true;
        }
    }

    // for unit test mock
    protected void sendRpc(WritePacket packet, RpcCallback<Void> callback) {
        lockManager.groupInfoManager.sendControlRequestToLeader(groupId, packet,
                DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, lockManager.raftClient.createDefaultTimeout(), callback);
    }

    private void applyNewLease(long now) {
        leaseEndNanos = newLeaseEndNanos;
        cancelExpireTask();
        int id = ++expireTaskId;
        expireTask = lockManager.scheduleInIoThread(() -> execExpireTask(id), newLeaseEndNanos - now, TimeUnit.NANOSECONDS);
    }

    private void cancelExpireTask() {
        if (expireTask != null) {
            expireTask.cancel(false);
            expireTask = null;
        }
    }

    private void execExpireTask(int expectExpireTaskId) {
        opLock.lock();
        try {
            // The timer may already have queued this task before cancellation or renewal.
            if (expireTask == null || expectExpireTaskId != expireTaskId) {
                return;
            }
            expireTask = null;
            state = STATE_NOT_LOCKED;
            resetLeaseEndNanos();
            log.warn("lock lease expired, groupId={}, key={}, autoRenewal={}", groupId, key, autoRenewal != null);
            if (expireListener != null) {
                fireCallbackTaskInLock(expireListener);
            }
            cancelInLock("lock expired and op canceled");
            if (autoRenewal != null) {
                autoRenewal.startTaskInLock();
            }
        } finally {
            opLock.unlock();
        }
    }

    private void cancelInLock(String reason) {
        if (tryLockRpc != null) {
            log.info("defer unlock until tryLock result, groupId={}, key={}, reason={}", groupId, key, reason);
        }
        if (timedOutOp != null && timedOutOp.timedOutVersion == lockVersion) {
            timedOutOp.clearTimeout();
        }
        if (autoRenewal != null) {
            autoRenewal.cancelTaskInLock();
        }
        if (currentOp != null) {
            currentOp.markFinishInLock(null, new NetException(reason));
        }
    }

    @Override
    public void unlock() throws KvException, NetException {
        new Op(Op.OP_TYPE_UNLOCK).executeSync();
    }

    @Override
    public void unlock(FutureCallback<Void> callback) {
        unlock(callback, false);
    }

    @Override
    public void unlock(FutureCallback<Void> callback, boolean force) {
        Op op = new Op(Op.OP_TYPE_UNLOCK);
        op.force = force;
        op.executeAsync(callback);
    }

    private boolean isUnlocking() {
        return currentOp != null && currentOp.opType == Op.OP_TYPE_UNLOCK;
    }

    private void revokeLocalLease() {
        if (state == STATE_LOCKED) {
            // Keep the confirmed release target until unlock succeeds.
            state = STATE_ACCEPTED;
            resetLeaseEndNanos();
            cancelExpireTask();
        }
    }

    private void unlock0(Op op) {
        if (state == STATE_NOT_LOCKED) {
            if (!op.force || lockVersion == 0) {
                log.warn("skip unlock without a local lease, groupId={}, key={}, force={}", groupId, key, op.force);
                op.markFinishInLock(null, null);
                return;
            }
            log.warn("force unlock without a local lease, groupId={}, key={}, lockVersion={}",
                    groupId, key, lockVersion);
            state = STATE_UNKNOWN;
        }
        revokeLocalLease();
        cancelInLock("canceled by unlock");
        currentOp = op;
        if (tryLockRpc == null) {
            sendUnlock(op, lockVersion);
        }
    }

    private void sendUnlock(Op op, long version) {
        if (op == null && lockManager.raftClient.getStatus() != RaftClient.STATUS_RUNNING) {
            log.warn("client not running, skip best-effort unlock, groupId={}, key={}, lockVersion={}",
                    groupId, key, version);
            return;
        }
        try {
            KvReq req = new KvReq(groupId, key.getData(), lockVersionBytes(version));
            sendRpc(new EncodableBodyWritePacket(Commands.DTKV_UNLOCK, req), op != null ? op : (p, ex) -> {
                if (ex != null) {
                    log.warn("best-effort unlock failed, groupId={}, key={}, lockVersion={}", groupId, key, version, ex);
                } else {
                    logUnlockResult(version, p.bizCode);
                }
            });
        } catch (Throwable e) {
            if (op != null) {
                op.failInLock(e);
            } else {
                log.warn("best-effort unlock failed, groupId={}, key={}, lockVersion={}", groupId, key, version, e);
            }
        }
    }

    private void logUnlockResult(long version, int bizCode) {
        if (bizCode == KvCodes.SUCCESS || bizCode == KvCodes.LOCK_BY_OTHER) {
            log.info("unlock completed, groupId={}, key={}, code={}", groupId, key, KvCodes.toStr(bizCode));
        } else {
            log.warn("unlock returned {}, groupId={}, key={}, lockVersion={}",
                    KvCodes.toStr(bizCode), groupId, key, version);
        }
    }

    private static byte[] lockVersionBytes(long version) {
        return ByteBuffer.allocate(8).putLong(KvReq.OFFSET_LOCK_VERSION, version).array();
    }

    @Override
    public void renew() {
        new Op(Op.OP_TYPE_RENEW).executeSync();
    }

    @Override
    public void renew(FutureCallback<Void> callback) {
        new Op(Op.OP_TYPE_RENEW).executeAsync(callback);
    }

    private void renew0(Op op) {
        if (state != STATE_LOCKED) {
            throw new IllegalStateException("not locked by current client");
        }
        if (currentOp != null) {
            throw new IllegalStateException(currentOp.opTypeStr() + " operation in progress");
        }
        long now = System.nanoTime();
        if (leaseEndNanos - now <= 0) {
            throw new IllegalStateException("lease expired");
        }
        currentOp = op;
        newLeaseEndNanos = now + leaseNanos;

        KvReq req = new KvReq(groupId, key.getData(), lockVersionBytes(lockVersion));
        sendRpc(new EncodableBodyWritePacket(Commands.DTKV_RENEW_LOCK, req), op);
    }

    @Override
    public boolean isHeldByCurrentClient() {
        return getLeaseRestMillis() > 0;
    }

    @Override
    public long getLeaseRestMillis() {
        long rest = leaseEndNanos - System.nanoTime();
        if (rest < 0) {
            rest = 0;
        }
        return TimeUnit.NANOSECONDS.toMillis(rest);
    }

    @Override
    public void close() {
        lockManager.removeLock(this);
    }

    void closeImpl() {
        opLock.lock();
        try {
            if (state == STATE_CLOSED) {
                return;
            }
            revokeLocalLease();
            boolean unlocking = isUnlocking();
            boolean needSendUnlock = state == STATE_ACCEPTED && !unlocking;
            if (unlocking && tryLockRpc == null) {
                log.info("unlock already in flight, skip duplicate on close, groupId={}, key={}", groupId, key);
            }
            state = STATE_CLOSED;
            cancelInLock("canceled by close");
            if (needSendUnlock) {
                log.info("best-effort unlock on close, groupId={}, key={}", groupId, key);
                sendUnlock(null, lockVersion);
            }
        } catch (Exception e) {
            log.error("lock close error, groupId={}, key={}", groupId, key, e);
        } finally {
            opLock.unlock();
        }
    }

    void processLockPush(int bizCode, byte[] value, long serverSideWaitNanos) {
        if (bizCode != KvCodes.SUCCESS || value == null || value.length != 16) {
            log.warn("ignore invalid lock push, groupId={}, key={}, code={}, valueLength={}",
                    groupId, key, KvCodes.toStr(bizCode), value == null ? 0 : value.length);
            return;
        }
        long pushVersion = DtUtil.JDK_OPS.getLong(value, KvReq.OFFSET_LOCK_VERSION);

        opLock.lock();
        try {
            if (timedOutOp != null && timedOutOp.timedOutVersion == pushVersion) {
                timedOutOp.onTryLockResult(bizCode, serverSideWaitNanos, null);
                return;
            }
            Op op = tryLockRpc != null ? tryLockRpc : currentOp;
            if (op == null || op.opType != Op.OP_TYPE_TRY_LOCK || pushVersion != lockVersion) {
                log.warn("ignore unmatched lock push, groupId={}, key={}, pushVersion={}, lockVersion={}",
                        groupId, key, pushVersion, lockVersion);
                return;
            }
            op.onTryLockResult(bizCode, serverSideWaitNanos, null);
        } catch (Exception e) {
            BugLog.log(e);
        } finally {
            opLock.unlock();
        }
    }

    static void checkLeaseMillis(long leaseMillis) {
        DtUtil.checkPositive(leaseMillis, "leaseMillis");
        if (leaseMillis < 1000) {
            log.warn("leaseMillis is too small: {}", leaseMillis);
        }
    }
}
