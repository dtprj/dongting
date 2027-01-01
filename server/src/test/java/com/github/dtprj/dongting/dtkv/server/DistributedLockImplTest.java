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

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.dtkv.DistributedLock;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NioClient;
import com.github.dtprj.dongting.net.PbIntWritePacket;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author huangli
 */
class DistributedLockImplTest extends ServerClientLockTest {

    @BeforeAll
    public static void setup() throws Exception {
        setupServerClient();
    }

    @AfterAll
    public static void teardown() {
        stopServerClient();
    }

    // ========== P0: Basic lock/unlock operations ==========

    @Test
    public void testLockOperationsInBizCallback() throws Exception {
        NioClient nio = client1.getRaftClient().getNioClient();
        Thread biz = nio.getBizExecutor().submit(Thread::currentThread).get(tick(1000), TimeUnit.MILLISECONDS);
        DistributedLock lock = client1.createLock(groupId, "test-lock-1".getBytes());
        PbIntWritePacket held = new PbIntWritePacket(groupId);
        assertTrue(nio.acquirePermit(held, client1.getRaftClient().createDefaultTimeout()));
        try {
            CallbackFuture<Boolean> first = new CallbackFuture<>();
            CallbackFuture<Void> renewed = new CallbackFuture<>();
            CompletableFuture<Void> done = first.thenAccept(acquired -> {
                assertSame(biz, Thread.currentThread());
                assertTrue(acquired);
                assertTrue(lock.isHeldByCurrentClient());
                lock.unlock();
                assertFalse(lock.isHeldByCurrentClient());
                assertEquals(0, lock.getLeaseRestMillis());

                assertTrue(lock.tryLock(15000, 0));
                lock.renew();
                long rest = lock.getLeaseRestMillis();
                assertTrue(rest > 14000 && rest <= 15000);

                // Renewal takes effect after confirmation, even while its callback is blocked.
                long threshold = 15000 - tick(40);
                WaitUtil.waitUtil(() -> lock.getLeaseRestMillis() < threshold, tick(500));
                client1.dropNextRpc = true;
                lock.renew(renewed);
                assertTrue(lock.getLeaseRestMillis() < threshold);
                client1.droppedRpc.run();
                WaitUtil.waitUtil(() -> lock.getLeaseRestMillis() > threshold, tick(500));
                assertFalse(renewed.isDone());
            });
            lock.tryLock(60000, 0, first);
            done.get(tick(1000), TimeUnit.MILLISECONDS);
            renewed.get(tick(1000), TimeUnit.MILLISECONDS);
        } finally {
            lock.close();
            nio.releasePermit(held);
        }
    }

    @Test
    public void testUnlockWithoutHoldingLock() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-2".getBytes());
        try {
            // unlock without holding lock should not throw exception
            assertDoesNotThrow(() -> lock.unlock(), "unlock without holding lock should not throw");
            assertFalse(lock.isHeldByCurrentClient());
        } finally {
            lock.close();
        }
    }

    // ========== P0: Multi-client competition ==========

    @Test
    public void testTwoClientsCompeteImmediateFail() {
        DistributedLock lock1 = client1.createLock(groupId, "test-lock-3".getBytes());
        DistributedLock lock2 = client2.createLock(groupId, "test-lock-3".getBytes());
        try {
            // client1 acquires lock
            assertTrue(lock1.tryLock(60000, 0));
            assertTrue(lock1.isHeldByCurrentClient());

            // client2 tries to acquire immediately, should fail
            boolean acquired = lock2.tryLock(60000, 0);
            assertFalse(acquired, "client2 should fail to acquire lock");
            assertFalse(lock2.isHeldByCurrentClient());

            // client1 still holds the lock
            assertTrue(lock1.isHeldByCurrentClient());
        } finally {
            lock1.close();
            lock2.close();
        }
    }

    @Test
    public void testTryLockTimeoutInBizThread() throws Exception {
        DistributedLock lock1 = client1.createLock(groupId, "test-lock-4".getBytes());
        DistributedLock lock2 = client2.createLock(groupId, "test-lock-4".getBytes());
        try {
            assertTrue(lock2.tryLock(60000, 0));
            long start = System.nanoTime();
            Future<Boolean> acquired = client1.getRaftClient().getNioClient().getBizExecutor()
                    .submit(() -> lock1.tryLock(60000, tick(30)));
            assertFalse(acquired.get(tick(500), TimeUnit.MILLISECONDS));
            assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(tick(30)));
            assertFalse(lock1.isHeldByCurrentClient());
            assertTrue(lock2.isHeldByCurrentClient());
        } finally {
            lock1.close();
            lock2.close();
        }
    }

    @Test
    public void testWaitExpiresBeforeSend() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-10".getBytes());
        try {
            client1.dropNextRpc = true;
            assertFalse(lock.tryLock(60000, tick(10)));
            client1.droppedRpc.run();
            lock.unlock(); // Wait for the deferred send to finish.
        } finally {
            lock.close();
        }
        assertEquals(0, client1.unlockCount);
    }

    @Test
    public void testLockPushWithBusyClient() throws Exception {
        byte[] key = "test-lock-5".getBytes();
        DistributedLock lock1 = client1.createLock(groupId, key);
        DistributedLock lock2 = client2.createLock(groupId, key);
        KvClient client3 = new KvClient();
        try {
            startClient(client3);
            DistributedLock lock3 = client3.createLock(groupId, key);
            assertTrue(lock2.tryLock(60000, 0));
            // Wait for both contenders to queue on the server before releasing the lock.
            Future<Boolean> f1 = client1.getRaftClient().getNioClient().getBizExecutor()
                    .submit(() -> lock1.tryLock(60000, tick(1000)));
            WaitUtil.waitUtil(2, () -> client2.list(groupId, key, 10).size(), tick(500));
            CallbackFuture<Boolean> f3 = new CallbackFuture<>();
            lock3.tryLock(60000, tick(1000), f3);
            WaitUtil.waitUtil(3, () -> client2.list(groupId, key, 10).size(), tick(500));

            lock2.unlock();
            assertTrue(f1.get(tick(500), TimeUnit.MILLISECONDS));
            assertTrue(lock1.isHeldByCurrentClient());
            assertFalse(f3.isDone());

            lock1.unlock();
            assertTrue(f3.get(tick(500), TimeUnit.MILLISECONDS));
            assertTrue(lock3.isHeldByCurrentClient());
        } finally {
            lock1.close();
            lock2.close();
            stopClient(client3);
        }
    }

    // ========== P0: Parameter validation ==========

    @Test
    public void testInvalidLeaseTime() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-6".getBytes());
        try {
            assertThrows(IllegalArgumentException.class, () -> lock.tryLock(0, 0));
            assertThrows(IllegalArgumentException.class, () -> lock.tryLock(-1000, 0));
        } finally {
            lock.close();
        }
    }

    @Test
    public void testWaitTimeoutGreaterThanLease() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-7".getBytes());
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> lock.tryLock(5000, 10000),
                    "waitLockTimeoutMillis must be less than or equal to leaseMillis");
        } finally {
            lock.close();
        }
    }

    @Test
    public void testNegativeWaitTimeout() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-8".getBytes());
        try {
            assertThrows(IllegalArgumentException.class,
                    () -> lock.tryLock(10000, -100));
        } finally {
            lock.close();
        }
    }

    // ========== P0: Lock instance lifecycle ==========

    @Test
    public void testCloseLockInstance() {
        byte[] key = "test-lock-9".getBytes();
        DistributedLock lock1 = client1.createLock(groupId, key);
        assertTrue(lock1.tryLock(60000, 0));
        client1.failNextRpc = true;
        assertThrows(NetException.class, lock1::unlock);
        assertFalse(lock1.isHeldByCurrentClient());
        assertEquals(1, client1.unlockCount);
        lock1.close();
        assertEquals(2, client1.unlockCount);

        assertThrows(IllegalStateException.class, () -> lock1.tryLock(60000, 0));
        assertThrows(IllegalStateException.class, lock1::renew);
        assertThrows(IllegalStateException.class, lock1::unlock);

        // Close releases the lock asynchronously.
        DistributedLock lock2 = client2.createLock(groupId, key);
        try {
            assertTrue(lock2.tryLock(60000, tick(500)));
        } finally {
            lock2.close();
        }
    }

    @Test
    public void testRecreateAfterClose() {
        byte[] key = "test-lock-11".getBytes();
        DistributedLock lock1 = client1.createLock(groupId, key);
        assertTrue(lock1.tryLock(60000, 0));
        long version = KvImpl.readLockVersion(client1.list(groupId, key, 1).get(0).getNode().data);
        client1.dropNextRpc = true; // Leave the previous lease on the server.
        lock1.unlock(null);
        assertFalse(lock1.isHeldByCurrentClient());
        lock1.close();
        assertEquals(1, client1.unlockCount);

        DistributedLock lock2 = client1.createLock(groupId, key);
        try {
            assertNotSame(lock1, lock2, "should return a new instance");
            assertTrue(lock2.tryLock(60000, 0), "new lock instance should work");
            assertTrue(KvImpl.readLockVersion(client1.list(groupId, key, 1).get(0).getNode().data) > version);
            client1.droppedRpc.run();
            lock2.renew();
        } finally {
            lock2.close();
        }
    }

    // ========== P1: Lease management ==========

    @Test
    public void testRenewWithoutHolding() {
        DistributedLock lock = client1.createLock(groupId, "test-lock-13".getBytes());
        try {
            assertThrows(IllegalStateException.class, lock::renew);
        } finally {
            lock.close();
        }
    }

    @Test
    public void testLeaseExpiresDuringRenewalInBizThread() throws Exception {
        CompletableFuture<Thread> expired = new CompletableFuture<>();
        DistributedLock lock = client1.createLock(groupId, "test-lock-14".getBytes(),
                () -> expired.complete(Thread.currentThread()));
        try {
            Future<Thread> biz = client1.getRaftClient().getNioClient().getBizExecutor().submit(() -> {
                assertTrue(lock.tryLock(tick(40), 0));
                client1.dropNextRpc = true; // Only expiry can wake the waiter.
                NetException ex = assertThrows(NetException.class, lock::renew);
                assertTrue(ex.getCause().getMessage().contains("lock expired"));
                assertFalse(lock.isHeldByCurrentClient());
                assertThrows(IllegalStateException.class, lock::renew);
                assertFalse(expired.isDone());
                return Thread.currentThread();
            });
            assertSame(biz.get(tick(500), TimeUnit.MILLISECONDS), expired.get(tick(500), TimeUnit.MILLISECONDS));
        } finally {
            lock.close();
        }
    }

    // ========== P1: Async operations ==========

    @Test
    public void testLateLockPush() throws Exception {
        byte[] key = "test-lock-17".getBytes();
        DistributedLock lock1 = client1.createLock(groupId, key);
        DistributedLock lock2 = client2.createLock(groupId, key);
        try {
            assertTrue(lock2.tryLock(60000, 0));
            client1.delayedPush = new CompletableFuture<>();
            AtomicInteger calls = new AtomicInteger();
            CallbackFuture<Boolean> future = new CallbackFuture<>();
            lock1.tryLock(60000, tick(100), (result, ex) -> {
                calls.incrementAndGet();
                future.call(result, ex);
            });
            WaitUtil.waitUtil(2, () -> client2.list(groupId, key, 10).size(), tick(500));
            lock2.unlock();
            Runnable push = client1.delayedPush.get(tick(500), TimeUnit.MILLISECONDS);
            assertFalse(future.get(tick(500), TimeUnit.MILLISECONDS));
            assertEquals(0, client1.unlockCount);

            push.run();
            push.run();
            assertFalse(lock1.isHeldByCurrentClient());
            assertTrue(lock2.tryLock(60000, tick(500)));
            assertEquals(1, calls.get());
        } finally {
            lock1.close();
            lock2.close();
        }
        assertEquals(1, client1.unlockCount);
    }

    @Test
    public void testAsyncUnlock() throws Exception {
        DistributedLock lock = client1.createLock(groupId, "test-lock-18".getBytes());
        try {
            // acquire lock
            assertTrue(lock.tryLock(60000, 0));

            // async unlock
            CallbackFuture<Void> future = new CallbackFuture<>();
            lock.unlock(future);
            future.get(tick(500), TimeUnit.MILLISECONDS);
            assertFalse(lock.isHeldByCurrentClient(), "should not hold lock after async unlock");
        } finally {
            lock.close();
        }
        assertEquals(1, client1.unlockCount);
    }

    // ========== P1: Concurrency control ==========

    @ParameterizedTest
    @CsvSource({"true, false, 0", "false, true, 1000", "false, true, 0"})
    public void testCancelPendingTryLock(boolean close, boolean heldByOther, int waitMillis) throws Exception {
        byte[] key = ("test-lock-20-" + heldByOther + "-" + waitMillis).getBytes();
        DistributedLock lock1 = client1.createLock(groupId, key);
        DistributedLock lock2 = client2.createLock(groupId, key);
        try {
            if (heldByOther) {
                assertTrue(lock2.tryLock(60000, 0));
            }
            // Hold the acquisition as if Raft were still looking for the leader.
            client1.dropNextRpc = true;
            AtomicInteger calls = new AtomicInteger();
            CallbackFuture<Boolean> future = new CallbackFuture<>();
            lock1.tryLock(60000, tick(waitMillis), (result, ex) -> {
                calls.incrementAndGet();
                future.call(result, ex);
            });
            assertThrows(IllegalStateException.class, () -> lock1.tryLock(2000, 1000));
            assertThrows(IllegalStateException.class, lock1::renew);
            CallbackFuture<Void> unlocked = new CallbackFuture<>();
            if (close) {
                lock1.close();
            } else {
                lock1.unlock(unlocked);
                assertFalse(unlocked.isDone());
            }
            ExecutionException ex = assertThrows(ExecutionException.class,
                    () -> future.get(tick(500), TimeUnit.MILLISECONDS));
            assertEquals(close ? "canceled by close" : "canceled by unlock", ex.getCause().getMessage());
            assertEquals(0, client1.unlockCount);

            client1.droppedRpc.run();
            if (!close) {
                unlocked.get(tick(500), TimeUnit.MILLISECONDS);
            }
            int releases = heldByOther && waitMillis == 0 ? 0 : 1;
            WaitUtil.waitUtil(releases, () -> client1.unlockCount, tick(500));
            if (heldByOther) {
                WaitUtil.waitUtil(1, () -> client2.list(groupId, key, 10).size(), tick(500));
                assertTrue(lock2.isHeldByCurrentClient());
            } else {
                WaitUtil.waitUtil(() -> client2.get(groupId, key) == null, tick(500));
            }
            assertEquals(1, calls.get());
            assertFalse(lock1.isHeldByCurrentClient());
        } finally {
            lock1.close();
            lock2.close();
        }
    }

    // ========== P1: Exception scenarios ==========

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testNetworkTimeout(boolean failImmediate) {
        DistributedLock lock = client1.createLock(groupId, "test-lock-22".getBytes());
        try {
            client1.offline = failImmediate;
            client1.failNextRpc = !failImmediate;
            assertThrows(NetException.class, () -> lock.tryLock(60000, 1000));
        } finally {
            client1.offline = false;
            lock.close();
        }
        assertEquals(0, client1.unlockCount);
    }
}
