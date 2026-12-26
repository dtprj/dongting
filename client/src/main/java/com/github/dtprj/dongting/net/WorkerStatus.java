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

import com.github.dtprj.dongting.buf.Buffers;
import com.github.dtprj.dongting.common.BitUtil;
import com.github.dtprj.dongting.common.LongObjMap;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
class WorkerStatus {
    private static final DtLog log = DtLogs.getLogger(WorkerStatus.class);
    final NioWorker worker;
    final IoWorkerQueue ioWorkerQueue;
    final Buffers buffers;
    final Timestamp ts;

    int retryConnect;
    int packetsToWrite;

    private boolean iteratingPendingQueue;
    private final LongObjMap<PacketInfoReq> pendingRequests = new LongObjMap<>();

    private final ArrayList<PacketInfoReq> tempSortList = new ArrayList<>();

    private static final int BUCKET_SHIFT = 25; // about 33.55ms
    private final LongObjMap<TimeoutBucket> timeoutBuckets = new LongObjMap<>();
    private TimeoutBucket lastAddBucket;
    long nextTimeoutNanos;

    // linked list of channels with pending parse data (a partial length prefix or a packet
    // under decoding), ordered by packetStartTimeNanos
    DtChannelImpl decodeListHead, decodeListTail;

    // Channels with outstanding writes, ordered by writeStartNanos.
    DtChannelImpl writeListHead, writeListTail;

    long nextAddOrder;

    private int toReleaseCount;
    private long toReleaseBytes;

    public WorkerStatus(NioWorker worker, IoWorkerQueue ioWorkerQueue, Buffers buffers, Timestamp ts) {
        this.worker = worker;
        this.ioWorkerQueue = ioWorkerQueue;
        this.buffers = buffers;
        this.ts = ts;
        this.nextTimeoutNanos = nextBucketNanos(ts.nanoTime);
    }

    public void addPacketsToWrite(int delta) {
        this.packetsToWrite = Math.max(packetsToWrite + delta, 0);
    }

    void batchReleasePermit(int bytes) {
        toReleaseCount++;
        toReleaseBytes += bytes;
        if (toReleaseCount >= 15 || toReleaseBytes >= 150_000) {
            flushPermits();
        }
    }

    void flushPermits() {
        if (toReleaseCount > 0) {
            worker.owner.releasePermit(toReleaseCount, toReleaseBytes);
            toReleaseCount = 0;
            toReleaseBytes = 0;
        }
    }

    private boolean isInDecodeList(DtChannelImpl dtc) {
        return dtc.decodePrev != null || decodeListHead == dtc;
    }

    void addToDecodeList(DtChannelImpl dtc) {
        if (isInDecodeList(dtc)) {
            return;
        }
        dtc.decodePrev = decodeListTail;
        dtc.decodeNext = null;
        if (decodeListTail == null) {
            decodeListHead = dtc;
        } else {
            decodeListTail.decodeNext = dtc;
        }
        decodeListTail = dtc;
    }

    void removeFromDecodeList(DtChannelImpl dtc) {
        if (!isInDecodeList(dtc)) {
            return;
        }
        if (dtc.decodePrev == null) {
            decodeListHead = dtc.decodeNext;
        } else {
            dtc.decodePrev.decodeNext = dtc.decodeNext;
        }
        if (dtc.decodeNext == null) {
            decodeListTail = dtc.decodePrev;
        } else {
            dtc.decodeNext.decodePrev = dtc.decodePrev;
        }
        dtc.decodePrev = null;
        dtc.decodeNext = null;
    }

    boolean isInWriteList(DtChannelImpl dtc) {
        return dtc.writePrev != null || writeListHead == dtc;
    }

    void startWriteTimer(DtChannelImpl dtc) {
        dtc.writeStartNanos = ts.nanoTime;
        if (dtc == writeListTail) {
            return;
        }
        removeFromWriteList(dtc);
        dtc.writePrev = writeListTail;
        if (writeListTail == null) {
            writeListHead = dtc;
        } else {
            writeListTail.writeNext = dtc;
        }
        writeListTail = dtc;
    }

    void removeFromWriteList(DtChannelImpl dtc) {
        if (!isInWriteList(dtc)) {
            return;
        }
        if (dtc.writePrev == null) {
            writeListHead = dtc.writeNext;
        } else {
            dtc.writePrev.writeNext = dtc.writeNext;
        }
        if (dtc.writeNext == null) {
            writeListTail = dtc.writePrev;
        } else {
            dtc.writeNext.writePrev = dtc.writePrev;
        }
        dtc.writePrev = null;
        dtc.writeNext = null;
    }

    private void unlinkPendingReq(PacketInfoReq pi) {
        DtChannelImpl dtc = pi.dtc;
        PacketInfoReq prev = pi.prevInChannel;
        PacketInfoReq next = pi.nextInChannel;

        if (prev != null) {
            prev.nextInChannel = next;
        } else {
            dtc.pendingReqHead = next;
        }

        if (next != null) {
            next.prevInChannel = prev;
        } else {
            dtc.pendingReqTail = prev;
        }

        pi.nextInChannel = null;
        pi.prevInChannel = null;

        TimeoutBucket bucket = pi.timeoutBucket;
        bucket.remove(pi);
        if (bucket.head == null && bucket != lastAddBucket) {
            timeoutBuckets.remove(bucket.index);
        }
    }

    private void addToTimeoutBucket(PacketInfoReq pi) {
        long index = (pi.timeout.isTimeout(ts) ? ts.nanoTime : pi.timeout.deadlineNanos) >>> BUCKET_SHIFT;
        TimeoutBucket bucket = lastAddBucket;
        if (bucket == null || bucket.index != index) {
            // Keep the last bucket even when empty, to reuse it for consecutive RPCs.
            if (bucket != null && bucket.head == null) {
                timeoutBuckets.remove(bucket.index);
            }
            bucket = timeoutBuckets.get(index);
            if (bucket == null) {
                bucket = new TimeoutBucket(index);
                timeoutBuckets.put(index, bucket);
            }
            lastAddBucket = bucket;
        }
        bucket.add(pi);
    }

    public void addPendingReq(PacketInfoReq pi) {
        pi.markPending(nextAddOrder++);
        DtChannelImpl dtc = pi.dtc;

        PacketInfoReq old = pendingRequests.put(BitUtil.toLong(dtc.channelIndexInWorker, pi.packet.seq), pi);
        if (old != null) {
            // seq overflow and reuse, or bug
            String errMsg = "dup seq: old=" + old.packet + ", new=" + pi.packet;
            BugLog.log(errMsg);
            unlinkPendingReq(old);
            old.callFail(new NetException(errMsg));
        }
        addToTimeoutBucket(pi);

        // add to channel queue
        if (dtc.pendingReqHead == null) {
            dtc.pendingReqHead = pi;
        } else {
            dtc.pendingReqTail.nextInChannel = pi;
            pi.prevInChannel = dtc.pendingReqTail;
        }
        dtc.pendingReqTail = pi;
    }

    public PacketInfoReq removePendingReq(int channelIndex, int seq) {
        PacketInfoReq o = pendingRequests.remove(BitUtil.toLong(channelIndex, seq));
        if (o != null) {
            unlinkPendingReq(o);
        }
        return o;
    }

    public int pendingReqSize() {
        return pendingRequests.size();
    }

    public void cleanAllPendingReq() {
        if (iteratingPendingQueue) {
            throw new IllegalStateException("iteratingPendingQueue");
        }
        iteratingPendingQueue = true;
        ArrayList<PacketInfoReq> list = this.tempSortList;
        try {
            pendingRequests.forEach((key, pi) -> {
                unlinkPendingReq(pi);
                list.add(pi);
                return false;
            });
            if (list.isEmpty()) {
                return;
            }
            list.sort(this::compare);
            NetException e = new NetException("NioWorker closed");
            for (PacketInfoReq pi : list) {
                pi.callFail(e);
            }
        } finally {
            iteratingPendingQueue = false;
            list.clear();
        }
    }

    private int compare(PacketInfo a, PacketInfo b) {
        // addOrder may overflow, so we use subtraction to compare, can't use < or >
        long x = a.perfTimeOrAddOrder - b.perfTimeOrAddOrder;
        return x < 0 ? -1 : (x == 0 ? 0 : 1);
    }

    public void cleanPendingReqByChannel(DtChannelImpl dtc, Throwable ex) {
        NetException e = null;
        while (dtc.pendingReqHead != null) {
            PacketInfoReq pi = dtc.pendingReqHead;
            removePendingReq(dtc.channelIndexInWorker, pi.packet.seq);
            if (e == null) {
                e = new NetException("channel closed, cancel pending request in NioWorker", ex);
            }
            pi.callFail(e);
        }
    }

    static long nextBucketNanos(long nanos) {
        return ((nanos >>> BUCKET_SHIFT) + 1) << BUCKET_SHIFT;
    }

    void cleanPendingReqByTimeout(long now) {
        if (iteratingPendingQueue) {
            throw new IllegalStateException("iteratingPendingQueue");
        }
        long t = nextTimeoutNanos;
        nextTimeoutNanos = nextBucketNanos(now);
        if (pendingRequests.size() == 0) {
            return;
        }
        iteratingPendingQueue = true;
        ArrayList<PacketInfoReq> list = this.tempSortList;
        try {
            int bucketCount = 0;
            for (; now - t >= 0 && pendingRequests.size() > 0; t += 1L << BUCKET_SHIFT) {
                // t is the exclusive end of the expired bucket.
                TimeoutBucket bucket = timeoutBuckets.get((t - 1) >>> BUCKET_SHIFT);
                if (bucket == null || bucket.head == null) {
                    continue;
                }
                bucketCount++;
                do {
                    PacketInfoReq pi = bucket.head;
                    removePendingReq(pi.dtc.channelIndexInWorker, pi.packet.seq);
                    list.add(pi);
                } while (bucket.head != null);
            }
            if (list.isEmpty()) {
                return;
            }
            // Each bucket is already in add order.
            if (bucketCount > 1) {
                list.sort(this::compare);
            }
            for (PacketInfoReq pi : list) {
                WritePacket p = pi.packet;
                long timeout = pi.timeout.getTimeout(TimeUnit.MILLISECONDS);
                if (log.isDebugEnabled()) {
                    log.debug("drop timeout request: {}ms, cmd={}, seq={}, {}", timeout, p.command,
                            p.seq, pi.dtc.getChannel());
                }
                String msg = "request is timeout: " + timeout + "ms, cmd=" + p.command
                        + ", remote=" + pi.dtc.getRemoteAddr();
                pi.callFail(new NetTimeoutException(msg));
            }
        } finally {
            iteratingPendingQueue = false;
            list.clear();
        }
    }

}
