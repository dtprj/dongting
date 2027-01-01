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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.AutoRenewalLock;
import com.github.dtprj.dongting.dtkv.AutoRenewalLockListener;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
class AutoRenewalLockImplTest extends ServerClientLockTest {

    @BeforeAll
    public static void setup() throws Exception {
        setupServerClient();
        client1.mkdir(groupId, "test".getBytes());
    }

    @AfterAll
    public static void teardown() {
        stopServerClient();
    }

    static class Listener implements AutoRenewalLockListener {

        final AtomicInteger acquiredCount = new AtomicInteger(0);
        final AtomicInteger lostCount = new AtomicInteger(0);

        @Override
        public void onAcquired(AutoRenewalLock lock) {
            acquiredCount.incrementAndGet();
        }

        @Override
        public void onLost(AutoRenewalLock lock) {
            lostCount.incrementAndGet();
        }
    }

    @Test
    void testRenewAndReacquireWithBlockedListener() throws Exception {
        Thread biz = client1.getRaftClient().getNioClient().getBizExecutor()
                .submit(Thread::currentThread).get(tick(500), TimeUnit.MILLISECONDS);
        List<String> events = new CopyOnWriteArrayList<>();
        CompletableFuture<Thread> first = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AutoRenewalLockListener listener = new AutoRenewalLockListener() {
            @Override
            public void onAcquired(AutoRenewalLock lock) {
                events.add("acquired");
                first.complete(Thread.currentThread());
                release.join();
            }

            @Override
            public void onLost(AutoRenewalLock lock) {
                events.add("lost");
            }
        };
        AutoRenewalLock lock = client1.createAutoRenewalLock(groupId, "test.lock1".getBytes(), tick(50), listener);
        lock.start();
        try {
            assertSame(biz, first.get(tick(500), TimeUnit.MILLISECONDS));
            // After a failed renewal, both the retry and the next periodic renewal must run.
            client1.failNextRpc = true;
            WaitUtil.waitUtil(() -> !client1.failNextRpc, tick(500));
            int before = client1.renewCount;
            WaitUtil.waitUtil(() -> client1.renewCount >= before + 2, tick(500));
            assertTrue(lock.isHeldByCurrentClient());

            // Drop a renewal. Only expiry and reacquisition can produce another renewal.
            client1.dropNextRpc = true;
            WaitUtil.waitUtil(() -> !client1.dropNextRpc, tick(500));
            int dropped = client1.renewCount;
            WaitUtil.waitUtil(() -> client1.renewCount > dropped, tick(500));
            assertTrue(lock.isHeldByCurrentClient());
            assertEquals(List.of("acquired"), events);
        } finally {
            lock.stop(new DtTime(1, TimeUnit.SECONDS));
            release.complete(null);
        }
        assertFalse(lock.isHeldByCurrentClient());
        WaitUtil.waitUtil(List.of("acquired", "lost", "acquired", "lost"), () -> events, tick(500));
    }

    @Test
    void testMultipleClientsCompetition() {
        Listener listener1 = new Listener();
        Listener listener2 = new Listener();

        byte[] key = "test.lock4".getBytes();
        AutoRenewalLock lock1 = client1.createAutoRenewalLock(groupId, key, tick(40), listener1);
        AutoRenewalLock lock2 = client2.createAutoRenewalLock(groupId, key, tick(1000), listener2);
        lock1.start();
        WaitUtil.waitUtil(1, listener1.acquiredCount::get);
        lock2.start();
        WaitUtil.waitUtil(2, () -> client1.list(groupId, key, 10).size(), tick(500));

        // Keep client1 offline until client2 takes over, then let client1 rejoin the queue.
        client1.offline = true;
        WaitUtil.waitUtil(1, listener1.lostCount::get);
        WaitUtil.waitUtil(1, listener2.acquiredCount::get);
        assertFalse(lock1.isHeldByCurrentClient());
        client1.offline = false;
        WaitUtil.waitUtil(2, () -> client2.list(groupId, key, 10).size(), tick(500));

        lock2.stop(new DtTime(1, TimeUnit.SECONDS));
        WaitUtil.waitUtil(2, listener1.acquiredCount::get);
        assertFalse(lock2.isHeldByCurrentClient());
        lock1.stop(new DtTime(1, TimeUnit.SECONDS));
    }

    @Test
    void testCloseBeforeAcquire() {
        Listener listener1 = new Listener();
        Listener listener2 = new Listener();

        byte[] key = "test.lock6".getBytes();

        // First client holds the lock
        AutoRenewalLock lock1 = client1.createAutoRenewalLock(groupId, key, 1000, listener1);
        lock1.start();
        WaitUtil.waitUtil(1, listener1.acquiredCount::get);

        // Second client tries to get the same lock (will wait)
        AutoRenewalLock lock2 = client2.createAutoRenewalLock(groupId, key, 1000, listener2);
        lock2.start();
        WaitUtil.waitUtil(2, () -> client1.list(groupId, key, 10).size(), tick(500));
        lock2.stop(new DtTime(1, TimeUnit.SECONDS));
        WaitUtil.waitUtil(1, () -> client1.list(groupId, key, 10).size(), tick(500));

        assertEquals(0, listener2.acquiredCount.get());
        assertEquals(0, listener2.lostCount.get());

        lock1.stop(new DtTime(1, TimeUnit.SECONDS));
    }

    @Test
    void testDuplicateLockCreation() {
        byte[] key = "test.lock9".getBytes();
        Listener listener = new Listener();

        client1.dropNextRpc = true;
        AutoRenewalLock lock1 = client1.createAutoRenewalLock(groupId, key, tick(5000), listener);

        // The key is reserved even before start().
        assertThrows(IllegalStateException.class, () -> client1.createAutoRenewalLock(
                groupId, key, tick(5000), listener));
        assertThrows(IllegalStateException.class, () -> client1.createLock(groupId, key));

        lock1.stop(new DtTime(1, TimeUnit.SECONDS));
        assertTrue(client1.dropNextRpc);
        client1.dropNextRpc = false;
        assertEquals(0, listener.acquiredCount.get());
        assertEquals(0, listener.lostCount.get());

        AutoRenewalLock lock2 = client1.createAutoRenewalLock(groupId, key, tick(5000), listener);
        lock2.start();
        lock2.stop(new DtTime(1, TimeUnit.SECONDS));
        client1.createLock(groupId, key).close();
    }

    @Test
    void testInvalidParameters() {
        byte[] key = "test.lock10".getBytes();
        Listener listener = new Listener();

        // Invalid lease time
        assertThrows(IllegalArgumentException.class, () -> client1.createAutoRenewalLock(groupId, key, 0, listener));

        assertThrows(IllegalArgumentException.class, () -> client1.createAutoRenewalLock(groupId, key, -1000, listener));

        assertThrows(IllegalArgumentException.class, () -> client1.createAutoRenewalLock(groupId, key, 1, listener));

        // Null listener
        assertThrows(NullPointerException.class, () -> client1.createAutoRenewalLock(groupId, key, tick(5000), null));
    }
}
