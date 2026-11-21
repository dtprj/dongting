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
package com.github.dtprj.dongting.fiber;

import com.github.dtprj.dongting.common.DtUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.servutil.DtPriorityQueue;

import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
public class Fiber extends WaitSource {
    private static final DtLog log = DtLogs.getLogger(Fiber.class);
    protected boolean daemon;

    long scheduleTimeout;
    DtPriorityQueue.Node<Fiber> scheduleNode; // created lazily on first schedule

    boolean started;
    boolean ready;
    boolean finished;

    boolean interrupted;

    WaitSource source;
    FiberCondition[] sourceConditions;

    @SuppressWarnings("rawtypes")
    FiberFrame stackTop;

    Object inputObj;
    Throwable inputEx;

    short signalCountInEachRound;
    // (round << 16) | signalCountInCurrentRound
    int roundInfo;

    public Fiber(String name, FiberGroup fiberGroup, FiberFrame<Void> entryFrame) {
        super(name, fiberGroup);
        this.stackTop = entryFrame;
        this.signalCountInEachRound = 1;
        this.roundInfo = 1;
        entryFrame.init(this);
    }

    public Fiber setDaemon(boolean daemon) {
        checkBeforeStart();
        this.daemon = daemon;
        return this;
    }

    public boolean isDaemon() {
        return daemon;
    }

    public Fiber setSignalCountInEachRound(int signalCountInEachRound) {
        checkBeforeStart();
        this.signalCountInEachRound = (short) signalCountInEachRound;
        this.roundInfo = this.signalCountInEachRound;
        return this;
    }

    private void checkBeforeStart() {
        if (started) {
            throw new FiberException("fiber already started: " + name);
        }
    }

    public static <T> FrameCallResult call(FiberFrame<T> subFrame, FrameCall<T> resumePoint) {
        Dispatcher.call(subFrame, resumePoint);
        return FrameCallResult.CALL_NEXT_FRAME;
    }

    public static <I> FrameCallResult resume(I input, FrameCall<I> resumePoint) {
        Dispatcher.resume(input, null, resumePoint);
        return FrameCallResult.RETURN;
    }

    static FrameCallResult resumeEx(Throwable ex) {
        Dispatcher.resume(null, ex, null);
        return FrameCallResult.RETURN;
    }

    public static FrameCallResult sleep(long millis, FrameCall<Void> resumePoint) {
        DtUtil.checkPositive(millis, "millis");
        return Dispatcher.sleep(TimeUnit.MILLISECONDS.toNanos(millis), resumePoint);
    }

    public static FrameCallResult sleep(long time, TimeUnit unit, FrameCall<Void> resumePoint) {
        DtUtil.checkPositive(time, "time");
        return Dispatcher.sleep(unit.toNanos(time), resumePoint);
    }

    public static FrameCallResult sleepUntilShouldStop(long millis, FrameCall<Void> resumePoint) {
        DtUtil.checkPositive(millis, "millis");
        return Dispatcher.sleepUntilShouldStop(TimeUnit.MILLISECONDS.toNanos(millis), resumePoint);
    }

    public static FrameCallResult yield(FrameCall<Void> resumePoint) {
        Dispatcher.yield(resumePoint);
        return FrameCallResult.SUSPEND;
    }

    public static FiberException fatal(Throwable ex) {
        // assert in dispatcher thread, otherwise ex throws
        DispatcherThread t = DispatcherThread.currentDispatcherThread();
        boolean oldShouldStop = t.currentGroup.shareStatusSource.isShouldStop();
        t.currentGroup.requestShutdown(true);
        if (oldShouldStop) {
            return new FiberException("fatal ex", ex);
        } else {
            log.error("encountered fatal error, raft group will shutdown", ex);
            return new FiberException("encountered fatal error, raft group will shutdown", ex);
        }
    }

    public static FrameCallResult frameReturn() {
        return FrameCallResult.RETURN;
    }

    @SuppressWarnings("rawtypes")
    void popFrame() {
        if (stackTop != null) {
            FiberFrame f = stackTop;
            stackTop = f.prev;
            f.prev = null;
        }
    }

    @SuppressWarnings("rawtypes")
    void pushFrame(FiberFrame frame) {
        if (stackTop != null) {
            frame.prev = stackTop;
        }
        stackTop = frame;
    }

    public void interrupt() {
        group.checkGroup();
        Dispatcher dispatcher = group.dispatcher;
        dispatcher.interrupt(this);
    }

    @Override
    protected void prepare(Fiber waitFiber, boolean timeout) {
        if (waitFiber.scheduleTimeout > 0) {
            waitFiber.inputObj = timeout ? Boolean.FALSE : Boolean.TRUE;
        } else {
            waitFiber.inputObj = null;
        }
        waitFiber.source = null;
    }

    public FrameCallResult join(FrameCall<Void> resumePoint) {
        Fiber currentFiber = check();
        if (finished) {
            return Fiber.resume(null, resumePoint);
        }
        return Dispatcher.awaitOn(currentFiber, this, 0, resumePoint);
    }

    public FrameCallResult join(long millis, FrameCall<Boolean> resumePoint) {
        DtUtil.checkPositive(millis, "millis");
        Fiber currentFiber = check();
        if (finished) {
            return Fiber.resume(Boolean.TRUE, resumePoint);
        }
        return Dispatcher.awaitOn(currentFiber, this, TimeUnit.MILLISECONDS.toNanos(millis), resumePoint);
    }

    public FiberFuture<Void> join() {
        check();
        if (!started || finished) {
            return FiberFuture.completedFuture(group, null);
        }
        Fiber waitSource = this;
        FiberFuture<Void> fu = group.newFuture("join-" + this);
        FiberFrame<Void> entryFrame = new SimpleFrame<>("waitFinish",
                frame -> waitSource.join(v -> {
                    fu.complete(null);
                    return Fiber.frameReturn();
                }));
        Fiber f = new Fiber("wait-finish", group, entryFrame) {
            private String toStr;

            @Override
            public String toString() {
                if (toStr == null) {
                    toStr = super.toString() + "-" + waitSource;
                }
                return toStr;
            }
        }.setDaemon(true);
        group.start(f, false);
        return fu;
    }

    private Fiber check() {
        Fiber fiber = Dispatcher.getCurrentFiberAndCheck(group);
        if (fiber == this) {
            throw new FiberException("can't join self");
        }
        return fiber;
    }

    public void start() {
        group.checkGroup();
        group.start(Fiber.this, false);
    }

    public boolean isStarted() {
        group.checkGroup();
        return started;
    }

    public boolean isFinished() {
        group.checkGroup();
        return finished;
    }

    void cleanSchedule() {
        scheduleTimeout = 0;
    }

    public static Fiber currentFiber() {
        FiberGroup g = DispatcherThread.currentGroup();
        return g == null ? null : g.currentFiber;
    }

    @Override
    public String toString() {
        return "Fiber:" + name + "@" + Integer.toHexString(hashCode());
    }
}
