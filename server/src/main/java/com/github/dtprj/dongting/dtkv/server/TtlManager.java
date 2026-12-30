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
package com.github.dtprj.dongting.dtkv.server;

import com.github.dtprj.dongting.common.ByteArray;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.RaftRole;

import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * @author huangli
 */
class TtlManager {
    private static final DtLog log = DtLogs.getLogger(TtlManager.class);
    private final Timestamp ts;
    private final Consumer<TtlInfo> expireCallback;

    final TreeSet<TtlInfo> ttlQueue = new TreeSet<>();
    final HashSet<TtlInfo> pendingQueue = new HashSet<>();
    // All retries have the same delay, so failure order is retry order.
    private final LinkedHashSet<TtlInfo> retryQueue = new LinkedHashSet<>();
    final TtlTask task;
    boolean stop;
    private RaftRole role;

    long defaultDelayNanos = 1_000_000_000L; // 1 second
    long retryDelayNanos = 1_000_000_000L; // 1 second

    static final int MAX_RETRY_BATCH = 10;
    static final int MAX_EXPIRE_BATCH = 50;

    // may overflow, but not a problem
    private int ttlInfoIndex;

    public TtlManager(Timestamp ts, Consumer<TtlInfo> expireCallback) {
        this.ts = ts;
        this.expireCallback = expireCallback;
        this.task = new TtlTask();
    }

    class TtlTask extends DtKVExecutor.DtKVExecutorTask {

        @Override
        protected long execute() {
            long nextRetry = Long.MAX_VALUE;
            if (!retryQueue.isEmpty()) {
                Iterator<TtlInfo> it = retryQueue.iterator();
                int count = 0;
                while (it.hasNext()) {
                    TtlInfo ttlInfo = it.next();
                    long delay = ttlInfo.retryNanos - ts.nanoTime;
                    if (delay > 0 || count++ >= MAX_RETRY_BATCH) {
                        nextRetry = Math.max(0, delay);
                        break;
                    }
                    it.remove();
                    ttlQueue.add(ttlInfo);
                }
            }
            if (!ttlQueue.isEmpty()) {
                Iterator<TtlInfo> it = ttlQueue.iterator();
                int count = 0;
                while (it.hasNext()) {
                    if (count++ >= MAX_EXPIRE_BATCH) {
                        return 0;
                    }
                    TtlInfo ttlInfo = it.next();
                    long delay = ttlInfo.expireNanos - ts.nanoTime;
                    if (delay > 0) {
                        return Math.min(nextRetry, delay);
                    }
                    it.remove();
                    pendingQueue.add(ttlInfo);
                    try {
                        expireCallback.accept(ttlInfo);
                    } catch (Throwable e) {
                        retry(ttlInfo, e);
                        BugLog.log(e);
                        return Math.min(nextRetry, retryDelayNanos);
                    }
                }
            }
            return Math.min(nextRetry, defaultDelayNanos());
        }

        @Override
        protected boolean shouldPause() {
            return role != RaftRole.leader;
        }

        @Override
        protected boolean shouldStop() {
            return stop;
        }

        @Override
        protected long defaultDelayNanos() {
            return defaultDelayNanos;
        }
    }

    public void retry(TtlInfo ttlInfo, Throwable ex) {
        if (stop || !pendingQueue.remove(ttlInfo)) {
            return;
        }
        ttlInfo.retryNanos = ts.nanoTime + retryDelayNanos;
        retryQueue.add(ttlInfo);
        if (retryQueue.size() == 1) {
            task.signal();
        }
        log.warn("expire failed: {}", ex.toString());
    }

    public void initTtl(long raftIndex, ByteArray key, KvNodeEx n, KvImpl.OpContext ctx) {
        if (ctx.ttlMillis <= 0) {
            return;
        }
        if (addNodeTtlAndAddToQueue(raftIndex, key, n, ctx)) {
            task.signal();
        }
    }

    // this method should be idempotent
    public void updateTtl(long raftIndex, ByteArray key, KvNodeEx newNode, KvImpl.OpContext ctx) {
        if (ctx.ttlMillis <= 0) {
            return;
        }
        TtlInfo ttlInfo = newNode.ttlInfo;
        if (ttlInfo == null) {
            return;
        }
        if (ttlInfo.raftIndex >= raftIndex) {
            // this occurs after install snapshot, since KvImpl.updateTtl/doPutInLock may not create new KvNodeEx, and
            // takeSnapshot may save newer ttlInfo than snapshot lastIncludedIndex.
            return;
        }
        doRemove(ttlInfo);
        if (addNodeTtlAndAddToQueue(raftIndex, key, newNode, ctx)) {
            task.signal();
        }
    }

    private boolean addNodeTtlAndAddToQueue(long raftIndex, ByteArray key, KvNodeEx n, KvImpl.OpContext ctx) {
        TtlInfo ttlInfo = new TtlInfo(key, raftIndex, ctx.operator, ctx.leaderCreateTimeMillis, ctx.ttlMillis,
                ctx.localCreateNanos + ctx.ttlMillis * 1_000_000, ttlInfoIndex++);
        n.ttlInfo = ttlInfo;
        ttlQueue.add(ttlInfo);
        return ttlQueue.first() == ttlInfo;
    }

    public void remove(KvNodeEx n) {
        doRemove(n.ttlInfo);
    }

    private void doRemove(TtlInfo ti) {
        if (ti == null) {
            return;
        }
        if (!ttlQueue.remove(ti) && !pendingQueue.remove(ti)) {
            retryQueue.remove(ti);
        }
    }

    public void roleChange(RaftRole newRole) {
        try {
            role = newRole;
            ttlQueue.addAll(pendingQueue);
            pendingQueue.clear();
            ttlQueue.addAll(retryQueue);
            retryQueue.clear();
            task.signal();
        } catch (Throwable e) {
            BugLog.log(e);
        }
    }

    public void reset() {
        ttlQueue.clear();
        pendingQueue.clear();
        retryQueue.clear();
    }
}


final class TtlInfo implements Comparable<TtlInfo> {

    final ByteArray key;
    final long raftIndex;
    final UUID owner;
    final long leaderTtlStartMillis;
    final long ttlMillis;
    final long expireNanos;
    private final int ttlInfoIndex;

    long retryNanos;

    TtlInfo(ByteArray key, long raftIndex, UUID owner, long leaderTtlStartMillis, long ttlMillis,
            long expireNanos, int ttlInfoIndex) {
        this.key = key;
        this.raftIndex = raftIndex;
        this.owner = owner;
        this.leaderTtlStartMillis = leaderTtlStartMillis;
        this.ttlMillis = ttlMillis;
        this.expireNanos = expireNanos;
        this.ttlInfoIndex = ttlInfoIndex;
    }

    @Override
    public int compareTo(TtlInfo o) {
        long x = this.expireNanos - o.expireNanos;
        if (x < 0) {
            return -1;
        } else if (x > 0) {
            return 1;
        } else {
            int y = this.ttlInfoIndex - o.ttlInfoIndex;
            //noinspection UseCompareMethod
            return y < 0 ? -1 : y > 0 ? 1 : 0;
        }
    }
}
