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
package com.github.dtprj.dongting.net;

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.common.AbstractLifeCircle;
import com.github.dtprj.dongting.common.DtException;
import com.github.dtprj.dongting.common.DtThreadFactory;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.common.FutureCallback;
import com.github.dtprj.dongting.common.PerfCallback;
import com.github.dtprj.dongting.common.PerfConsts;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * @author huangli
 */
public abstract class NioNet extends AbstractLifeCircle {
    private static final DtLog log = DtLogs.getLogger(NioNet.class);
    public static final int SIZE_DELTA = 128 * 1024;
    private final NioConfig config;
    final NioStatus nioStatus;
    ExecutorService bizExecutor;
    private final PerfCallback perfCallback;

    protected final ReentrantLock lock = new ReentrantLock();
    private final Condition pendingReqCond = lock.newCondition();
    private final Condition pendingBytesCond = lock.newCondition();

    private final boolean server;

    public NioNet(NioConfig config) {
        DtUtil.checkPositive(config.bizThreads, "bizThreads");
        this.config = config;
        this.nioStatus = DtUtil.JDK_OPS.newNioStatus();
        this.perfCallback = config.perfCallback;
        this.server = config instanceof NioServerConfig;
        if (config.maxPacketSize < config.maxBodySize + SIZE_DELTA) {
            throw new IllegalArgumentException("maxPacketSize should greater than maxBodySize plus 128KB.");
        }
    }

    /**
     * register processor use default executor.
     */
    public void register(int cmd, ReqProcessor<?> processor) {
        if (status != STATUS_NOT_START) {
            throw new DtException("processor should register before start");
        }
        processor.useDefaultExecutor = true;
        nioStatus.registerProcessor(cmd, processor);
    }

    /**
     * register processor use specific executor, if executorService is null, run in io thread.
     */
    public void register(int cmd, ReqProcessor<?> processor, Executor executor) {
        if (status != STATUS_NOT_START) {
            throw new DtException("processor should register before start");
        }
        processor.executor = executor;
        nioStatus.registerProcessor(cmd, processor);
    }

    <T> void send(NioWorker worker, Peer peer, WritePacket request, DecoderCallbackCreator<T> decoder,
                  DtTime timeout, RpcCallback<T> callback) {
        send0(worker, peer, null, request, decoder, timeout, callback);
    }

    <T> void push(DtChannelImpl dtc, WritePacket request, DecoderCallbackCreator<T> decoder,
                  DtTime timeout, RpcCallback<T> callback) {
        send0(dtc.workerStatus.worker, null, dtc, request, decoder, timeout, callback);
    }

    private <T> void send0(NioWorker worker, Peer peer, DtChannelImpl dtc, WritePacket request,
                           DecoderCallbackCreator<T> decoder, DtTime timeout,
                           RpcCallback<T> callback) {
        boolean acquired = false;
        try {
            int estimateSize = generalCheck(request, timeout, callback);
            request.packetType = decoder != null ? PacketType.TYPE_REQ : PacketType.TYPE_ONE_WAY;

            if (!server && !request.permitAcquired) {
                acquired = acquirePermit(request, timeout, estimateSize);
            }
        } catch (Throwable e) {
            if (e instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            Thread current = Thread.currentThread();
            if (current instanceof WorkerThread) {
                ((WorkerThread) current).worker.deferInIoThread(() -> FutureCallback.callFail(callback, e));
            } else {
                FutureCallback.callFail(callback, e);
            }
            request.clean();
            return;
        }
        PacketInfo wd = new PacketInfoReq(this, peer, peer != null ? null : dtc,
                request, timeout, callback, decoder, acquired);
        worker.writeReqInBizThreads(wd);
    }

    /** If this returns true, the caller owns the permit across sends and must release it. */
    public boolean acquirePermit(WritePacket request, DtTime timeout) throws InterruptedException {
        return acquirePermit(request, timeout, checkPacketSize(request));
    }

    private boolean acquirePermit(WritePacket request, DtTime timeout, int estimateSize) throws InterruptedException {
        if (request.skipPermit) {
            return false;
        }
        // Waiting in the I/O thread would prevent other requests from completing.
        boolean noWait = request.acquirePermitNoWait || Thread.currentThread() instanceof WorkerThread;
        while (true) {
            int maxPending = config.maxOutRequests;
            long maxPendingBytes = config.maxOutBytes;
            if (maxPending <= 0 && maxPendingBytes <= 0) {
                return false;
            }

            long t = perfCallback.takeTime(PerfConsts.RPC_D_ACQUIRE);
            lock.lock();
            try {
                if (request.permitAcquired) {
                    throw new IllegalStateException("request already holds a permit");
                }
                if (maxPending > 0 && nioStatus.outPendingRequests + 1 > maxPending) {
                    if (noWait) {
                        throw new NetPermitException("too many pending requests");
                    }
                    if (!pendingReqCond.await(timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS)) {
                        throw new NetTimeoutException("too many pending requests, client wait permit timeout in "
                                + timeout.getTimeout(TimeUnit.MILLISECONDS) + " ms", true);
                    }
                    // re-check all
                    continue;
                }
                if (maxPendingBytes > 0 && nioStatus.outPendingBytes + estimateSize > maxPendingBytes) {
                    if (noWait) {
                        throw new NetPermitException("too many pending bytes");
                    }
                    if (!pendingBytesCond.await(timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS)) {
                        throw new NetTimeoutException("too many pending bytes, client wait permit timeout in "
                                + timeout.getTimeout(TimeUnit.MILLISECONDS) + " ms", true);
                    }
                    // re-check all
                    continue;
                }
                request.permitAcquired = true;
                nioStatus.outPendingRequests++;
                nioStatus.outPendingBytes += estimateSize;
            } finally {
                lock.unlock();
                perfCallback.fireTime(PerfConsts.RPC_D_ACQUIRE, t);
            }
            return true;
        }
    }

    private <T> int generalCheck(WritePacket request, DtTime timeout, RpcCallback<T> callback) {
        Objects.requireNonNull(timeout);
        Objects.requireNonNull(callback);
        Objects.requireNonNull(request);
        DtUtil.checkPositive(request.command, "request.command");

        if (status != STATUS_RUNNING) {
            throw new NetException("error NioNet state: " + status, true);
        }

        int estimateSize = checkPacketSize(request);
        DtUtil.JDK_OPS.acquireFence();
        return estimateSize;
    }

    private int checkPacketSize(WritePacket request) {
        // can't invoke actualSize() here because seq and timeout field is not set yet
        int estimateSize = request.calcMaxPacketSize();
        if (estimateSize > config.maxPacketSize || estimateSize < 0) {
            throw new NetException("estimateSize overflow", true);
        }
        int bodySize = request.actualBodySize();
        if (bodySize > config.maxBodySize || bodySize < 0) {
            throw new NetException("packet body size " + bodySize
                    + " exceeds max body size " + config.maxBodySize, true);
        }
        return estimateSize;
    }

    public final void releasePermit(WritePacket request) {
        if (!request.permitAcquired) {
            BugLog.log("request does not hold a permit");
            return;
        }
        try {
            int estimateSize = request.calcMaxPacketSize();
            releasePermit(estimateSize);
        } catch (Throwable e) {
            log.error("release permit fail", e);
        } finally {
            request.permitAcquired = false;
        }
    }

    protected void releasePermit(int bytes) {
        releasePermit(1, bytes);
    }

    protected final void releasePermit(int count, long totalBytes) {
        NioStatus nioStatus = this.nioStatus;
        lock.lock();
        try {
            nioStatus.outPendingRequests -= count;
            if (nioStatus.outPendingRequests < 0) {
                BugLog.log("pendingRequests is " + nioStatus.outPendingRequests);
                nioStatus.outPendingRequests = 0;
            }
            nioStatus.outPendingBytes -= totalBytes;
            if (nioStatus.outPendingBytes < 0) {
                BugLog.log("pendingBytes is " + nioStatus.outPendingBytes);
                nioStatus.outPendingBytes = 0;
            }
            pendingReqCond.signalAll();
            pendingBytesCond.signalAll();
        } finally {
            lock.unlock();
        }
    }

    protected void createBizExecutor() {
        int bizThreads = config.bizThreads;
        bizExecutor = new ThreadPoolExecutor(bizThreads, bizThreads,
                1, TimeUnit.MINUTES, new LinkedBlockingQueue<>(),
                new DtThreadFactory(config.name + "Biz", false));
    }

    void stopWorker(NioWorker worker, DtTime timeout) {
        try {
            if (worker != null) {
                worker.stop(timeout, true);
            }
        } catch (Exception e) {
            log.error("stop worker fail: worker={}, error={}", worker.thread.getName(), e.toString());
        }
    }

    protected void shutdownBizExecutor(DtTime timeout) {
        if (bizExecutor != null) {
            bizExecutor.shutdown();
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            if (timeout != null) {
                long rest = timeout.rest(TimeUnit.MILLISECONDS);
                if (rest > 0) {
                    try {
                        if (!bizExecutor.awaitTermination(rest, TimeUnit.MILLISECONDS)) {
                            log.warn("bizExecutor not terminated in {} ms", rest);
                        }
                    } catch (InterruptedException e) {
                        DtUtil.restoreInterruptStatus();
                    }
                }
            }
        }
    }

    public static HostPort parseHostPort(String hostPortStr) {
        int x = hostPortStr.lastIndexOf(':');
        if (x < 0 || x == hostPortStr.length() - 1) {
            throw new IllegalArgumentException("not 'host:port' format:" + hostPortStr);
        }
        String host = hostPortStr.substring(0, x).trim();
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        int port = Integer.parseInt(hostPortStr.substring(x + 1).trim());
        return new HostPort(host, port);
    }

    public ExecutorService getBizExecutor() {
        return bizExecutor;
    }
}
