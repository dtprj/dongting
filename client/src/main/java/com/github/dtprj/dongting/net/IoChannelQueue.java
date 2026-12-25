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

import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.codec.EncodeContext;
import com.github.dtprj.dongting.common.DtBugException;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.IndexedQueue;
import com.github.dtprj.dongting.common.PerfCallback;
import com.github.dtprj.dongting.common.PerfConsts;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
class IoChannelQueue {
    private static final DtLog log = DtLogs.getLogger(IoChannelQueue.class);

    static final int MAX_BUFFER_SIZE = 256 * 1024;
    private static final int MAX_GATHER_SIZE = 64;
    private final WorkerStatus workerStatus;
    private final DtChannelImpl dtc;
    private SelectionKey selectionKey;

    private RefBuffer writeBuffer;
    private final ArrayList<ByteBuffer> writeBufList = new ArrayList<>();
    private ByteBuffer[] gatheringBufferCache;
    private int gatheringBufferCacheOffset = -1;
    private int bytesToWrite;
    private int packetsInBuffer;

    private final ArrayList<WritePacket> pendingCleanPackets = new ArrayList<>();

    private final IndexedQueue<PacketInfo> subQueue = new IndexedQueue<>(8);
    private PacketInfoReq oneWayCallback;
    private IndexedQueue<PacketInfoReq> oneWayCallbacks;
    private boolean writing;

    // Only complete request frames advance these orders, not intermediate batches of a large request.
    private long lastEncodedOrder;
    private long lastWrittenOrder;
    private IndexedQueue<PacketInfoReq> deferredRpcs;

    // -1: not started; 0: prepared, but the header didn't fit in the previous buffer.
    private int headEncodedBytes = -1;
    private final EncodeContext encodeContext;

    private final PerfCallback perfCallback;

    public IoChannelQueue(NioConfig config, WorkerStatus workerStatus, DtChannelImpl dtc) {
        this.workerStatus = workerStatus;
        this.dtc = dtc;
        lastEncodedOrder = lastWrittenOrder = workerStatus.nextAddOrder - 1;
        this.encodeContext = new EncodeContext(workerStatus.buffers);
        this.perfCallback = config.perfCallback;
    }

    public void setSelectionKey(SelectionKey selectionKey) {
        this.selectionKey = selectionKey;
    }

    private void callFail(PacketInfo pi, boolean callClean, Throwable ex) {
        if (callClean) {
            pi.packet.clean();
        }
        if (pi instanceof PacketInfoReq) {
            ((PacketInfoReq) pi).callFail(ex);
        }
    }

    public void enqueue(PacketInfo packetInfo) {
        WritePacket wf = packetInfo.packet;
        if (wf.sendState == WritePacket.ENQUEUED) {
            callFail(packetInfo, false, new DtBugException("WritePacket is used"));
            return;
        }
        wf.sendState = WritePacket.ENQUEUED;
        if (dtc.closed || dtc.closePending) {
            callFail(packetInfo, true, new NetException("channel closed before enqueue", dtc.closeCause));
            return;
        }

        packetInfo.perfTimeOrAddOrder = perfCallback.takeTimeAndRefresh(PerfConsts.RPC_D_CHANNEL_QUEUE, workerStatus.ts);
        subQueue.addLast(packetInfo);
        workerStatus.addPacketsToWrite(1);

        if (workerStatus.isInWriteList(dtc)) {
            return;
        }
        workerStatus.startWriteTimer(dtc);
        if (!writing) {
            try {
                selectionKey.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
            } catch (CancelledKeyException e) {
                // the socket was closed by external code, close the channel so queued packets fail
                dtc.workerStatus.worker.close(dtc, e);
                return;
            }
            perfCallback.fire(PerfConsts.RPC_C_MARK_WRITE);
        }
    }

    // called when channel is closing
    public void cleanChannelQueue(Throwable ex) {
        workerStatus.removeFromWriteList(dtc);
        this.writeBufList.clear();
        this.gatheringBufferCacheOffset = -1;
        this.bytesToWrite = 0;
        cleanPendingPackets();
        if (packetsInBuffer > 0) {
            workerStatus.addPacketsToWrite(-packetsInBuffer);
            packetsInBuffer = 0;
        }
        releaseWriteBuffer();

        if (subQueue.size() > 0) {
            NetException e = new NetException("channel closed, cancel request still in IoChannelQueue", ex);
            do {
                failHead(e);
            } while (subQueue.size() > 0);
        }
        cleanOneWayCallbacks(new NetException("channel closed, cancel oneway request still in IoChannelQueue.", ex));
        finishDeferredRpcs(true);
    }

    boolean isWritten(PacketInfoReq pi) {
        return pi.perfTimeOrAddOrder - lastWrittenOrder <= 0;
    }

    void deferRpc(PacketInfoReq pi) {
        if (deferredRpcs == null) {
            deferredRpcs = new IndexedQueue<>(4);
        }
        deferredRpcs.addLast(pi);
    }

    private void finishDeferredRpcs(boolean closing) {
        IndexedQueue<PacketInfoReq> q = deferredRpcs;
        if (q == null) {
            return;
        }
        // Results can arrive out of send order.
        for (int n = q.size(); n > 0; n--) {
            PacketInfoReq pi = q.pollFirst();
            if (closing || isWritten(pi)) {
                pi.finishRpc();
            } else {
                q.addLast(pi);
            }
        }
    }

    private void cleanPendingPackets() {
        if (!pendingCleanPackets.isEmpty()) {
            for (WritePacket wp : pendingCleanPackets) {
                wp.clean();
            }
            pendingCleanPackets.clear();
        }
    }

    private void cleanOneWayCallbacks(Throwable ex) {
        if (oneWayCallback != null) {
            finishOneWayCallback(oneWayCallback, ex);
            oneWayCallback = null;
        }
        if (oneWayCallbacks != null) {
            PacketInfoReq pi;
            while ((pi = oneWayCallbacks.pollFirst()) != null) {
                finishOneWayCallback(pi, ex);
            }
        }
    }

    private void finishOneWayCallback(PacketInfoReq pi, Throwable ex) {
        // clean is called
        // normal packet: in handleEncodeFinish()
        // pre-encoded packet: in cleanPendingPackets(), called in cleanChannelQueue()/processWriteEvent()
        if (ex == null) {
            pi.callSuccess(null);
        } else {
            callFail(pi, false, ex);
        }
    }

    public boolean prepareWriteBuffer(Timestamp roundTime) {
        // writeBufList still has unwritten segments
        if (!writeBufList.isEmpty()) {
            return true;
        }

        if (writeBuffer != null) {
            if (writeBuffer.getBuffer().remaining() > 0) {
                return true;
            } else {
                BugLog.log("writeBuffer is not null but remaining is 0");
                releaseWriteBuffer();
            }
        }

        if (subQueue.size() == 0) {
            return false;
        }

        writeBuffer = alloc(roundTime);
        ByteBuffer buf = writeBuffer.getBuffer();
        // On encode failure the worker closes the channel and drains the queue and buffers.
        encodePacketsToBuffer(buf, roundTime);
        buf.flip();

        if (writeBufList.isEmpty()) {
            if (buf.remaining() == 0) {
                releaseWriteBuffer();
                workerStatus.removeFromWriteList(dtc);
                return false;
            }
            bytesToWrite = buf.remaining();
        } else {
            bytesToWrite = 0;
            for (int size = writeBufList.size(), i = 0; i < size; i++) {
                bytesToWrite += writeBufList.get(i).remaining();
            }
        }
        return true;
    }

    private RefBuffer alloc(Timestamp roundTime) {
        // not accurate
        // can't invoke actualSize() here because seq and timeout field is not set yet
        int totalSize = 0;
        for (int size = subQueue.size(), i = 0; i < size; i++) {
            PacketInfo pi = subQueue.get(i);
            int packetSize;
            if (i == 0 && headEncodedBytes >= 0) {
                packetSize = pi.packet.calcMaxPacketSize() - headEncodedBytes;
                if (packetSize <= 0) {
                    BugLog.log("rest is {}, packetClass={}", packetSize, pi.packet.getClass().getName());
                    return RefBuffer.EMPTY;
                }
            } else if (pi.timeout.deadlineNanos - roundTime.nanoTime <= 0) {
                continue;
            } else {
                packetSize = pi.packet.calcMaxPacketSize() - pi.packet.getTotalPreEncodedBufferSize();
            }
            totalSize += packetSize;
            if (totalSize >= MAX_BUFFER_SIZE) {
                return workerStatus.buffers.borrowDirectLocal(MAX_BUFFER_SIZE);
            }
        }
        if (totalSize <= 0) {
            // all packet timeout, not bug
            log.info("total size is {}", totalSize);
            return RefBuffer.EMPTY;
        }
        return workerStatus.buffers.borrowDirectLocal(totalSize);
    }

    private void encodePacketsToBuffer(ByteBuffer buf, Timestamp roundTime) {
        int lastSlicePos = 0;
        PacketInfo pi;
        while ((pi = subQueue.getFirst()) != null) {
            if (headEncodedBytes < 0) {
                if (!prepareEncode(pi, roundTime)) {
                    String msg = "timeout before send: " + pi.timeout.getTimeout(TimeUnit.MILLISECONDS) + "ms";
                    failHead(new NetTimeoutBeforeSendException(msg));
                    continue;
                }
                headEncodedBytes = 0;
            }

            WritePacket packet = pi.packet;
            int oldPos = buf.position();
            if (packet.encode(encodeContext, buf)) {
                handleEncodeFinish(pi);
                if (!writeBufList.isEmpty()) {
                    lastSlicePos = sliceBuf(buf, lastSlicePos, writeBufList);
                }
                continue;
            }

            headEncodedBytes += buf.position() - oldPos;
            if (!packet.hasPreEncodedBuffer()) {
                if (buf.position() == 0) {
                    throw failHeadOnBug("encode fail when buffer is empty");
                }
                if (!writeBufList.isEmpty()) {
                    sliceBuf(buf, lastSlicePos, writeBufList);
                }
                return;
            }

            lastSlicePos = sliceBuf(buf, lastSlicePos, writeBufList);
            ByteBuffer preBuf = packet.getPreEncodedBuffer();
            if (preBuf == null || !preBuf.hasRemaining()) {
                throw failHeadOnBug("preEncoded buffer is null or empty");
            }
            writeBufList.add(preBuf);
            // WritePacket.encode() checks the total body size on completion.
            encodeContext.pending += preBuf.remaining();
            headEncodedBytes += preBuf.remaining();
        }
    }

    private PacketInfo pollHead() {
        headEncodedBytes = -1;
        encodeContext.reset();
        return subQueue.pollFirst();
    }

    private void failHead(Throwable ex) {
        PacketInfo pi = pollHead();
        workerStatus.addPacketsToWrite(-1);
        callFail(pi, true, ex);
    }

    private DtBugException failHeadOnBug(String msg) {
        DtBugException ex = new DtBugException(msg);
        BugLog.log(ex);
        failHead(ex);
        return ex;
    }

    private static int sliceBuf(ByteBuffer buf, int from, ArrayList<ByteBuffer> list) {
        int pos = buf.position();
        if (from >= pos) {
            return from;
        }
        int oldLimit = buf.limit();
        buf.position(from);
        buf.limit(pos);
        list.add(buf.slice());
        buf.limit(oldLimit);
        buf.position(pos);
        return pos;
    }

    private void handleEncodeFinish(PacketInfo pi) {
        WritePacket f = pi.packet;
        if (f.hasPreEncodedBuffer()) {
            throw failHeadOnBug("hasPreEncodedBuffer should be false after encode finished");
        }
        boolean preEncoded = f.getTotalPreEncodedBufferSize() > 0;
        if (f.packetType == PacketType.TYPE_REQ) {
            lastEncodedOrder = pi.perfTimeOrAddOrder;
        } else if (f.packetType == PacketType.TYPE_ONE_WAY) {
            // TYPE_ONE_WAY is always PacketInfoReq, see NioNet.send0()
            if (oneWayCallback == null) {
                oneWayCallback = (PacketInfoReq) pi;
            } else {
                if (oneWayCallbacks == null) {
                    oneWayCallbacks = new IndexedQueue<>(4);
                }
                oneWayCallbacks.addLast((PacketInfoReq) pi);
            }
        }
        pollHead();
        packetsInBuffer++;
        if (preEncoded) {
            pendingCleanPackets.add(f);
        } else {
            f.clean();
        }
    }

    private boolean prepareEncode(PacketInfo pi, Timestamp roundTime) {
        perfCallback.fireTimeAndRefresh(PerfConsts.RPC_D_CHANNEL_QUEUE, pi.perfTimeOrAddOrder, 1, 0, workerStatus.ts);
        WritePacket f = pi.packet;
        // request or one way request
        boolean request = f.packetType != PacketType.TYPE_RESP;
        DtTime t = pi.timeout;
        long rest = t.deadlineNanos - roundTime.nanoTime;
        if (rest <= 0) {
            if (request) {
                log.warn("request timeout before send: {}ms, cmd={}, seq={}, channel={}",
                        t.getTimeout(TimeUnit.MILLISECONDS), f.command, f.seq, pi.dtc.getChannel());
            } else {
                log.warn("response timeout before send: {}ms, cmd={}, seq={}, channel={}",
                        t.getTimeout(TimeUnit.MILLISECONDS), f.command, f.seq, pi.dtc.getChannel());
            }
            return false;
        }

        if (request) {
            if (!f.prepareForSend()) {
                return false;
            }
            f.seq = dtc.getAndIncSeq();
            f.timeout = rest;
            if (f.packetType == PacketType.TYPE_REQ) {
                // The peer may reject a request before reading the entire body.
                workerStatus.addPendingReq((PacketInfoReq) pi);
            }
        }
        return true;
    }

    public void processWriteEvent(SocketChannel sc, SelectionKey key, Timestamp roundTime) throws IOException {
        dtc.encodingOrDecoding = true;
        try {
            processWriteEvent0(sc, key, roundTime);
        } finally {
            dtc.encodingOrDecoding = false;
        }
    }

    private void processWriteEvent0(SocketChannel sc, SelectionKey key, Timestamp roundTime) throws IOException {
        if (prepareWriteBuffer(roundTime)) {
            writing = true;
            long startTime = perfCallback.takeTimeAndRefresh(PerfConsts.RPC_D_WRITE, roundTime);
            int bytes;
            if (!writeBufList.isEmpty()) {
                int listSize = writeBufList.size();
                int offset = gatheringBufferCacheOffset;
                ByteBuffer[] arr = this.gatheringBufferCache;
                if (offset < 0) {
                    if (arr == null || arr.length < listSize) {
                        arr = new ByteBuffer[Math.max(listSize, 8)];
                        this.gatheringBufferCache = arr;
                    }
                    writeBufList.toArray(arr);
                    offset = 0;
                }
                bytes = 0;
                WRITE_LOOP:
                while (offset < listSize) {
                    // split into multiple calls because gathering write may has limit (jdk11 not split internally)
                    int batchSize = Math.min(MAX_GATHER_SIZE, listSize - offset);
                    int written = (int) sc.write(arr, offset, batchSize);
                    bytes += written;
                    for (int i = offset, limit = offset + batchSize; i < limit; i++) {
                        if (arr[i].remaining() > 0) {
                            offset = i;
                            break WRITE_LOOP;
                        }
                    }
                    offset += batchSize;
                }
                gatheringBufferCacheOffset = offset;
            } else {
                bytes = sc.write(writeBuffer.getBuffer());
            }
            perfCallback.fireTimeAndRefresh(PerfConsts.RPC_D_WRITE, startTime, 1, bytes, roundTime);

            bytesToWrite -= bytes;
            if (bytesToWrite < 0) {
                BugLog.log("bytesToWrite is negative: {}", bytesToWrite);
                bytesToWrite = 0;
            }
            if (bytesToWrite > 0) {
                return;
            }

            // all data fully written
            if (!writeBufList.isEmpty()) {
                for (int size = writeBufList.size(), i = 0; i < size; i++) {
                    gatheringBufferCache[i] = null;
                }
                writeBufList.clear();
                gatheringBufferCacheOffset = -1;
            }
            cleanPendingPackets();
            workerStatus.addPacketsToWrite(-packetsInBuffer);
            releaseWriteBuffer();
            if (subQueue.size() == 0) {
                workerStatus.removeFromWriteList(dtc);
            } else if (packetsInBuffer > 0) {
                // A batch containing only part of a large packet is not progress.
                workerStatus.startWriteTimer(dtc);
            }
            packetsInBuffer = 0;
            if (lastWrittenOrder != lastEncodedOrder) {
                lastWrittenOrder = lastEncodedOrder;
                finishDeferredRpcs(false);
            }
            cleanOneWayCallbacks(null);
        } else {
            // no data to write
            writing = false;
            key.interestOps(SelectionKey.OP_READ);
            perfCallback.fire(PerfConsts.RPC_C_MARK_READ);
        }
    }

    private void releaseWriteBuffer() {
        RefBuffer bb = this.writeBuffer;
        if (bb != null) {
            bb.release();
            writeBuffer = null;
        }
    }
}
