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

import com.github.dtprj.dongting.dtkv.KvException;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftTimeoutException;
import com.github.dtprj.dongting.test.Tick;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Shared state of one stress test run: failure propagation, stop signal, statistics and fault windows.
 *
 * @author huangli
 */
public class StressState {
    private static final DtLog log = DtLogs.getLogger(StressState.class);
    private static final long FAULT_WINDOW_MAX_SECONDS = 420;
    private static final Set<String> DISCONNECT_MESSAGES = Set.of(
            "channel close", "channel closed", "peer disconnected", "no available channel",
            "channel closed before enqueue", "channel closed during dispatch",
            "channel closed, cancel pending request in NioWorker",
            "channel closed, cancel request still in IoChannelQueue");

    private final StressStats stats = new StressStats();
    private final long seed;
    private final AtomicReference<Failure> failure = new AtomicReference<>();
    private final AtomicBoolean stopRequested = new AtomicBoolean();
    private volatile FaultWindow faultWindow;
    private volatile long lastFaultEndNanos = System.nanoTime() - TimeUnit.SECONDS.toNanos(1);

    public StressState(long seed) {
        this.seed = seed;
    }

    public long getSeed() {
        return seed;
    }

    public StressStats getStats() {
        return stats;
    }

    public boolean isStopRequested() {
        return stopRequested.get();
    }

    public void requestStop() {
        stopRequested.set(true);
    }

    public boolean isFailed() {
        return failure.get() != null;
    }

    public void fail(String message) {
        fail(message, null);
    }

    public void fail(String message, Throwable cause) {
        Failure f = new Failure(message, cause);
        if (failure.compareAndSet(null, f)) {
            stopRequested.set(true);
            log.error(message, cause);
        } else {
            log.info("Ignoring additional failure: {}", message, cause);
        }
    }

    public void throwIfFailed() {
        Failure f = failure.get();
        if (f != null) {
            throw new AssertionError(f.message, f.cause);
        }
    }

    public void beginFault(int... groups) {
        Set<Integer> set = new HashSet<>();
        for (int groupId : groups) {
            set.add(groupId);
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(FAULT_WINDOW_MAX_SECONDS));
        faultWindow = new FaultWindow(Set.copyOf(set), end);
    }

    public void extendFaultWindow(long seconds) {
        FaultWindow window = faultWindow;
        if (window == null) {
            return;
        }
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        if (end > window.endNanos) {
            faultWindow = new FaultWindow(window.groups, end);
        }
    }

    public void endFault() {
        faultWindow = null;
        lastFaultEndNanos = System.nanoTime();
    }

    public boolean isInFaultWindow(int groupId) {
        FaultWindow window = faultWindow;
        return window != null && System.nanoTime() - window.endNanos < 0 && window.groups.contains(groupId);
    }

    public long getLastFaultEndNanos() {
        return lastFaultEndNanos;
    }

    /**
     * Tolerates only explicitly whitelisted transient failures of an affected group while a fault window is open.
     * Returns true when the caller may retry the operation.
     */
    public boolean handleTransient(String where, int groupId, Exception e, int... allowedKvCodes) {
        if (isInFaultWindow(groupId) && isExpectedTransient(e, allowedKvCodes)) {
            stats.operationFailures.incrementAndGet();
            log.debug("{}: tolerated transient failure, group={}, error={}", where, groupId, e.toString());
            return true;
        }
        fail(where + " failed, group=" + groupId + ", error=" + e, e);
        return false;
    }

    public static boolean isExpectedTransient(Throwable e, int... allowedKvCodes) {
        for (int i = 0; i < 16 && e != null; i++, e = e.getCause()) {
            if (e instanceof KvException && !isAllowedKvCode(((KvException) e).getCode(), allowedKvCodes)) {
                return false;
            }
            if (e instanceof NetCodeException) {
                return e.getCause() == null && isExpectedNetCode(((NetCodeException) e).getCode());
            }
            // RpcFuture wraps even decoder and callback failures in NetException.
            if (e.getCause() != null) {
                if (!isRpcWrapper(e)) {
                    return false;
                }
                continue;
            }
            String msg = e.getMessage();
            if (e.getClass() == NetException.class) {
                return !((NetException) e).isLocal() && msg != null && DISCONNECT_MESSAGES.contains(msg);
            }
            if (e.getClass() == RaftException.class) {
                return msg != null && (msg.equals("find leader fail recently")
                        || msg.startsWith("can't find leader for group ")
                        || msg.startsWith("no readable replica for group "));
            }
            return e instanceof KvException || e instanceof NetTimeoutException || e instanceof RaftTimeoutException
                    || e instanceof TimeoutException || e instanceof SocketTimeoutException
                    || e instanceof SocketException || e instanceof ClosedChannelException || e instanceof EOFException
                    || e.getClass() == IOException.class && "Broken pipe".equals(msg);
        }
        return false;
    }

    private static boolean isRpcWrapper(Throwable e) {
        if (e.getClass() == NetException.class) {
            return !((NetException) e).isLocal();
        }
        if (e.getClass() == RaftException.class) {
            return e.getMessage() != null && e.getMessage().startsWith("connect to leader ");
        }
        return e instanceof ExecutionException || e instanceof CompletionException || e instanceof KvException
                || e instanceof NetTimeoutException || e instanceof RaftTimeoutException;
    }

    private static boolean isAllowedKvCode(int code, int[] allowedKvCodes) {
        for (int allowed : allowedKvCodes) {
            if (code == allowed) {
                return true;
            }
        }
        return false;
    }

    private static boolean isExpectedNetCode(int code) {
        switch (code) {
            case CmdCodes.NOT_INIT:
            case CmdCodes.STOPPING:
            case CmdCodes.FLOW_CONTROL:
            case CmdCodes.NOT_RAFT_LEADER:
            case CmdCodes.RAFT_GROUP_NOT_FOUND:
            case CmdCodes.RAFT_GROUP_STOPPED:
            case CmdCodes.RAFT_GROUP_NOT_INIT:
                return true;
            default:
                return false;
        }
    }

    private static final class Failure {
        final String message;
        final Throwable cause;

        Failure(String message, Throwable cause) {
            this.message = message;
            this.cause = cause;
        }
    }

    private static final class FaultWindow {
        final Set<Integer> groups;
        final long endNanos;

        FaultWindow(Set<Integer> groups, long endNanos) {
            this.groups = groups;
            this.endNanos = endNanos;
        }
    }
}
