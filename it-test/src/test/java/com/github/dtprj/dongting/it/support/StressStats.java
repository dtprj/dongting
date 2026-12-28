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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verification statistics for one stress test run.
 *
 * @author huangli
 */
public class StressStats {
    public static final class Counter {
        private final String name;
        private final AtomicLong count = new AtomicLong();
        private volatile long lastProgressNanos = System.nanoTime();

        Counter(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public void increment() {
            count.incrementAndGet();
            lastProgressNanos = System.nanoTime();
        }

        public long get() {
            return count.get();
        }

        public long lastProgressNanos() {
            return lastProgressNanos;
        }
    }

    public final Counter rwVerify = new Counter("rwVerify");
    public final Counter advancedVerify = new Counter("advancedVerify");
    public final Counter watchEvents = new Counter("watchEvents");
    public final Counter manualLockVerify = new Counter("manualLockVerify");
    public final Counter autoLockVerify = new Counter("autoLockVerify");
    public final Counter autoRenewal = new Counter("autoRenewal");
    public final Counter mqVerify = new Counter("mqVerify");
    public final Counter mqConfirmed = new Counter("mqConfirmed");
    public final AtomicLong operationFailures = new AtomicLong();
    public final AtomicLong mqUncertainSent = new AtomicLong();
    public final AtomicLong mqUncertainObserved = new AtomicLong();

    /**
     * Counters that must advance after each fault recovery and without long stalls.
     * autoRenewal needs a full lease period and is checked at the end of the run instead.
     */
    public List<Counter> kvProgressCounters() {
        return List.of(rwVerify, advancedVerify, watchEvents, manualLockVerify, autoLockVerify);
    }

    public List<Counter> mqProgressCounters() {
        return List.of(mqVerify, mqConfirmed);
    }

    public List<Counter> progressCounters() {
        ArrayList<Counter> list = new ArrayList<>(kvProgressCounters());
        list.addAll(mqProgressCounters());
        return list;
    }

    public List<Counter> allCounters() {
        ArrayList<Counter> list = new ArrayList<>(progressCounters());
        list.add(autoRenewal);
        return list;
    }
}
