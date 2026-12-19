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

import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.RaftClient;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.internal.GroupInfoManagerEx;

import java.util.HashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * @author huangli
 */
public class LockManager {
    private static final DtLog log = DtLogs.getLogger(LockManager.class);

    private final HashMap<Integer, HashMap<ByteArray, DistributedLockImpl>> lockMap = new HashMap<>();
    final ReentrantLock managerOpLock = new ReentrantLock();

    final KvClient kvClient;
    final RaftClient raftClient;
    final GroupInfoManagerEx groupInfoManager;
    final Executor ioExecutor;

    private int nextLockId = 1;

    protected LockManager(KvClient kvClient) {
        this.kvClient = kvClient;
        this.raftClient = kvClient.getRaftClient();
        this.groupInfoManager = (GroupInfoManagerEx) raftClient.getGroupInfoManager();
        this.ioExecutor = groupInfoManager.getIoExecutor();
    }

    DistributedLock createLock(int groupId, byte[] key, Runnable expireListener) {
        return createLock(groupId, key, expireListener, 0, null);
    }

    AutoRenewalLock createAutoRenewLock(int groupId, byte[] key, long leaseMillis, AutoRenewalLockListener listener) {
        return createLock(groupId, key, null, leaseMillis, listener).autoRenewal;
    }

    private DistributedLockImpl createLock(int groupId, byte[] key, Runnable expireListener, long leaseMillis,
                                           AutoRenewalLockListener listener) {
        if (groupInfoManager.getGroup(groupId) == null) {
            throw new RaftException("group not found: " + groupId);
        }

        ByteArray keyBytes = new ByteArray(key);
        managerOpLock.lock();
        try {
            HashMap<ByteArray, DistributedLockImpl> m = lockMap.computeIfAbsent(groupId, k -> new HashMap<>());
            if (m.containsKey(keyBytes)) {
                throw new IllegalStateException("lock exists for the key: " + keyBytes);
            }
            DistributedLockImpl lock = createLockImpl(groupId, nextLockId++, keyBytes, expireListener);
            if (listener != null) {
                lock.autoRenewal = new AutoRenewalLockImpl(lock, leaseMillis, listener);
            }
            m.put(keyBytes, lock);
            return lock;
        } finally {
            managerOpLock.unlock();
        }
    }

    // for unit test
    protected DistributedLockImpl createLockImpl(int groupId, int lockId, ByteArray key, Runnable expireListener) {
        return new DistributedLockImpl(lockId, this, groupId, key, expireListener);
    }

    void removeLock(DistributedLockImpl lock) {
        managerOpLock.lock();
        try {
            HashMap<ByteArray, DistributedLockImpl> m = lockMap.get(lock.groupId);
            if (m == null) {
                log.error("no lock map found, groupId={}, key={}", lock.groupId, lock.key);
                return;
            }
            DistributedLockImpl current = m.get(lock.key);
            if (current == null) {
                log.error("no lock found, groupId={}, key={}", lock.groupId, lock.key);
                return;
            }

            if (current != lock) {
                log.error("lock not same, groupId={}, key={}", lock.groupId, lock.key);
                return;
            }

            lock.closeImpl();
            m.remove(lock.key);
            if (m.isEmpty()) {
                lockMap.remove(lock.groupId);
            }
        } finally {
            managerOpLock.unlock();
        }
    }

    void removeAllLock() {
        managerOpLock.lock();
        try {
            for (HashMap<ByteArray, DistributedLockImpl> m : lockMap.values()) {
                for (DistributedLockImpl lock : m.values()) {
                    lock.closeImpl();
                }
            }
            lockMap.clear();
        } finally {
            managerOpLock.unlock();
        }
    }

    void processLockPush(int groupId, KvReq req, int bizCode) {
        DistributedLockImpl lock;
        ByteArray key = new ByteArray(req.key);
        this.managerOpLock.lock();
        try {
            HashMap<ByteArray, DistributedLockImpl> groupLocks = lockMap.get(groupId);
            if (groupLocks == null) {
                log.info("group lock map not found: groupId={}, key={}", groupId, key);
                return;
            }
            lock = groupLocks.get(key);
            if (lock == null) {
                log.info("lock not found: groupId={}, key={}", groupId, key);
                return;
            }
        } finally {
            this.managerOpLock.unlock();
        }
        lock.processLockPush(bizCode, req.value, req.ttlMillis);
    }

    Future<?> scheduleInIoThread(Runnable task, long delay, TimeUnit unit) {
        return DtUtil.SCHEDULED_SERVICE.schedule(() -> ioExecutor.execute(task), delay, unit);
    }
}
