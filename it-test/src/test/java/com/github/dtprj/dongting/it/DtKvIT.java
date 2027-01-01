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
package com.github.dtprj.dongting.it;

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.DistributedLock;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.dtkv.KvResult;
import com.github.dtprj.dongting.dtkv.WatchEvent;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.StopResult;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ItCluster;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftClientConfig;
import com.github.dtprj.dongting.test.TestDir;
import com.github.dtprj.dongting.test.WaitUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestWatcher;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * dtkv functional tests sharing one real cluster, isolated by key prefix.
 *
 * @author huangli
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
public class DtKvIT {
    private static final DtLog log = DtLogs.getLogger(DtKvIT.class);

    private static final int GROUP_ID = 1;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    private static final int[] OBSERVER_IDS = {4};
    private static final int[] ALL_NODE_IDS = {1, 2, 3, 4};
    private static final int OBSERVER_ID = 4;

    private static ItCluster cluster;
    private static ClusterValidator validator;
    private static File tempDir;
    private static KvClient client1;
    private static KvClient client2;
    private static volatile boolean failed;
    private static volatile boolean setupComplete;

    @RegisterExtension
    static final TestWatcher FAILURE_WATCHER = new TestWatcher() {
        @Override
        public void testFailed(@NonNull ExtensionContext context, @Nullable Throwable cause) {
            failed = true;
        }
    };

    @BeforeAll
    static void setupCluster() throws Exception {
        tempDir = TestDir.createTestDir(DtKvIT.class.getSimpleName());
        Path dir = tempDir.toPath();
        cluster = new ItCluster(dir, ALL_NODE_IDS, ALL_NODE_IDS,
                ItUtil.withSmallStorage(new GroupDefinition(GROUP_ID, DTKV, MEMBER_IDS, OBSERVER_IDS)));
        cluster.start(tick(10));
        validator = new ClusterValidator(cluster);
        validator.initialize(ALL_NODE_IDS, GROUP_ID);
        validator.waitForConfig(GROUP_ID, ALL_NODE_IDS, Set.of(1, 2, 3), Set.of(4), tick(30));
        int leaderId = validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, tick(30));
        log.info("DtKvIT cluster ready, leader is {}", leaderId);
        client1 = openClient();
        client2 = openClient();
        setupComplete = true;
    }

    @AfterAll
    static void cleanupCluster() {
        if (validator != null) {
            validator.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        if (!failed && setupComplete && tempDir != null) {
            ItUtil.deleteDir(tempDir);
        }
    }

    private static KvClient openClient() {
        KvClient client = new KvClient();
        cluster.addClient(client);
        client.start();
        client.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
        client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);
        return client;
    }

    @Test
    void testCrudAndDirectory() {
        log.info("DtKvIT: CRUD and directory");
        client1.mkdir(GROUP_ID, bytes("crud"));
        byte[] key = key("crud", "key1");
        byte[] value = bytes("value1");
        client1.put(GROUP_ID, key, value);
        KvNode node = client1.get(GROUP_ID, key);
        assertNotNull(node);
        assertArrayEquals(value, node.data);
        assertNull(client1.get(GROUP_ID, key("crud", "missing")));

        byte[] updated = bytes("value2");
        client1.put(GROUP_ID, key, updated);
        assertArrayEquals(updated, client1.get(GROUP_ID, key).data);
        client1.remove(GROUP_ID, key);
        assertNull(client1.get(GROUP_ID, key));

        client1.mkdir(GROUP_ID, bytes("directory"));
        client1.mkdir(GROUP_ID, key("directory", "sub"));
        List<KvResult> rootList = client1.list(GROUP_ID, bytes("directory"), 10);
        assertTrue(rootList.stream().anyMatch(r -> Arrays.equals(r.getKeyInDir().getData(), bytes("sub"))),
                "Directory should contain sub");
        byte[] dirKey1 = key("directory", "sub.key1");
        byte[] dirKey2 = key("directory", "sub.key2");
        client1.put(GROUP_ID, dirKey1, bytes("value1"));
        client1.put(GROUP_ID, dirKey2, bytes("value2"));
        List<KvResult> subList = client1.list(GROUP_ID, key("directory", "sub"), 10);
        assertEquals(2, subList.size());
        assertTrue(subList.stream().anyMatch(r -> Arrays.equals(r.getKeyInDir().getData(), bytes("key1"))));
        assertTrue(subList.stream().anyMatch(r -> Arrays.equals(r.getKeyInDir().getData(), bytes("key2"))));
    }

    @Test
    void testBatchAndCas() {
        log.info("DtKvIT: batch operations and CAS");
        client1.mkdir(GROUP_ID, bytes("batch"));
        List<byte[]> keys = List.of(key("batch", "k1"), key("batch", "k2"), key("batch", "k3"));
        List<byte[]> values = List.of(bytes("v1"), bytes("v2"), bytes("v3"));
        List<KvResult> putResults = client1.batchPut(GROUP_ID, keys, values);
        assertEquals(3, putResults.size());
        for (KvResult result : putResults) {
            assertEquals(KvCodes.SUCCESS, result.getBizCode());
        }
        List<KvNode> getResults = client1.batchGet(GROUP_ID, keys);
        assertEquals(3, getResults.size());
        for (int i = 0; i < keys.size(); i++) {
            assertArrayEquals(values.get(i), getResults.get(i).data);
        }
        assertEquals(3, client1.batchRemove(GROUP_ID, keys).size());
        for (KvNode node : client1.batchGet(GROUP_ID, keys)) {
            assertNull(node);
        }

        client1.mkdir(GROUP_ID, bytes("cas"));
        byte[] casKey = key("cas", "key1");
        byte[] v1 = bytes("value1");
        byte[] v2 = bytes("value2");
        byte[] v3 = bytes("value3");
        assertTrue(client1.compareAndSet(GROUP_ID, casKey, null, v1));
        assertArrayEquals(v1, client1.get(GROUP_ID, casKey).data);
        assertTrue(client1.compareAndSet(GROUP_ID, casKey, v1, v2));
        assertArrayEquals(v2, client1.get(GROUP_ID, casKey).data);
        assertFalse(client1.compareAndSet(GROUP_ID, casKey, v1, v3));
        assertArrayEquals(v2, client1.get(GROUP_ID, casKey).data);
        assertTrue(client1.compareAndSet(GROUP_ID, casKey, v2, new byte[0]));
        assertNull(client1.get(GROUP_ID, casKey));
    }

    @Test
    void testTemporaryNodeTtlUpdateAndExpiry() {
        log.info("DtKvIT: temporary node TTL update and expiry");
        client1.mkdir(GROUP_ID, bytes("ttl"));
        byte[] key = key("ttl", "node");
        long originalTtlMillis = tick(300);
        long extendedTtlMillis = tick(1200);
        long createdNanos = System.nanoTime();
        client1.putTemp(GROUP_ID, key, bytes("temp"), originalTtlMillis);
        KvNode node = client1.get(GROUP_ID, key);
        assertNotNull(node);
        assertTrue(node.isTemp());
        assertArrayEquals(bytes("temp"), node.data);

        client1.updateTtl(GROUP_ID, key, extendedTtlMillis);
        long originalExpiryNanos = createdNanos + TimeUnit.MILLISECONDS.toNanos(originalTtlMillis);
        WaitUtil.waitUtil(() -> System.nanoTime() - originalExpiryNanos
                >= TimeUnit.MILLISECONDS.toNanos(tick(100)), tick(5000));
        assertNotNull(client1.get(GROUP_ID, key), "TTL update should extend the temporary node");
        WaitUtil.waitUtil(() -> client1.get(GROUP_ID, key) == null, tick(10_000));
    }

    @Test
    void testWatchAddModifyDeleteAndReconnect() throws Exception {
        log.info("DtKvIT: watch add/modify/delete and reconnect");
        client1.mkdir(GROUP_ID, bytes("watch"));
        byte[] addKey = key("watch", "add");
        byte[] modifyKey = key("watch", "modify");
        byte[] deleteKey = key("watch", "delete");
        byte[] modifyOld = bytes("watch-old");
        byte[] deleteValue = bytes("watch-delete");
        client1.put(GROUP_ID, modifyKey, modifyOld);
        client1.put(GROUP_ID, deleteKey, deleteValue);
        KvClient watchClient = new KvClient(new KvClientConfig(), new RaftClientConfig(),
                new NioClientConfig("DtKvWatchClient"));
        cluster.addClient(watchClient);
        Map<String, BlockingQueue<WatchEvent>> eventQueues = new ConcurrentHashMap<>();
        try {
            watchClient.start();
            watchClient.getRaftClient().clientAddNode(ItUtil.formatServiceServers(ALL_NODE_IDS));
            watchClient.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, new int[]{OBSERVER_ID});
            watchClient.getWatchManager().setListener(event -> eventQueues
                    .computeIfAbsent(new String(event.key, StandardCharsets.UTF_8), k -> new LinkedBlockingQueue<>())
                    .add(event));
            watchClient.getWatchManager().addWatch(GROUP_ID, addKey, modifyKey, deleteKey);

            byte[] v1 = bytes("watch-v1");
            client1.put(GROUP_ID, addKey, v1);
            byte[] v2 = bytes("watch-v2");
            client1.put(GROUP_ID, modifyKey, v2);
            client1.remove(GROUP_ID, deleteKey);
            WatchEvent addEvent = awaitWatchEvent(eventQueue(eventQueues, addKey),
                    addKey, WatchEvent.STATE_VALUE_EXISTS, v1, 0);
            awaitWatchEvent(eventQueue(eventQueues, modifyKey),
                    modifyKey, WatchEvent.STATE_VALUE_EXISTS, v2, 0);
            awaitWatchEvent(eventQueue(eventQueues, deleteKey),
                    deleteKey, WatchEvent.STATE_NOT_EXISTS, null, 0);

            watchClient.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, ALL_NODE_IDS);
            log.info("Stopping observer {} and writing while it is offline", OBSERVER_ID);
            assertEquals(StopResult.GRACEFUL, cluster.stopNode(OBSERVER_ID, tick(30)));
            byte[] v3 = bytes("watch-v3");
            client1.put(GROUP_ID, addKey, v3);
            assertArrayEquals(v3, client1.get(GROUP_ID, addKey).data);
            awaitWatchEvent(eventQueue(eventQueues, addKey),
                    addKey, WatchEvent.STATE_VALUE_EXISTS, v3, addEvent.raftIndex);
            int leaderId = validator.waitForLeader(GROUP_ID, MEMBER_IDS, tick(30));
            long checkpoint = nodeStatus(validator, leaderId).commitIndex;
            validator.waitForApplied(GROUP_ID, MEMBER_IDS, checkpoint, tick(30));
            assertNotNull(cluster.startNode(OBSERVER_ID, tick(30)));
            validator.waitForApplied(GROUP_ID, ALL_NODE_IDS, checkpoint, tick(30));
            validator.waitForLeader(GROUP_ID, ALL_NODE_IDS, leaderId, tick(30));

            byte[] v4 = bytes("watch-v4");
            client1.put(GROUP_ID, addKey, v4);
            awaitWatchEvent(eventQueue(eventQueues, addKey),
                    addKey, WatchEvent.STATE_VALUE_EXISTS, v4, 0);
            assertArrayEquals(v4, client1.get(GROUP_ID, addKey).data);
        } finally {
            watchClient.stop(new DtTime(tick(5), TimeUnit.SECONDS));
        }
    }

    @Test
    void testLockContentionAndHandoff() throws Exception {
        log.info("DtKvIT: lock contention and waiting handoff");
        client1.mkdir(GROUP_ID, bytes("lock"));
        byte[] key = key("lock", "contention");
        long leaseMillis = tick(10_000);
        DistributedLock lock1 = client1.createLock(GROUP_ID, key);
        DistributedLock lock2 = client2.createLock(GROUP_ID, key);
        try {
            assertTrue(lock1.tryLock(leaseMillis, 0));
            assertTrue(lock1.isHeldByCurrentClient());
            assertFalse(lock2.tryLock(leaseMillis, 0));
            assertFalse(lock2.isHeldByCurrentClient());

            CallbackFuture<Boolean> waited = new CallbackFuture<>();
            lock2.tryLock(leaseMillis, tick(5000), waited);
            lock1.unlock();
            assertTrue(waited.get(tick(10), TimeUnit.SECONDS));
            assertTrue(lock2.isHeldByCurrentClient());
            assertFalse(lock1.tryLock(leaseMillis, 0));

            lock2.unlock();
            assertFalse(lock2.isHeldByCurrentClient());
            assertTrue(lock1.tryLock(leaseMillis, 0));
            lock1.unlock();
        } finally {
            lock1.close();
            lock2.close();
        }
    }

    @Test
    void testLockRenewalExtendsLease() {
        log.info("DtKvIT: lock renewal extends the lease");
        client1.mkdir(GROUP_ID, bytes("lock"));
        byte[] key = key("lock", "renewal");
        long leaseMillis = tick(2000);
        DistributedLock lock = client1.createLock(GROUP_ID, key);
        try {
            long acquireNanos = System.nanoTime();
            assertTrue(lock.tryLock(leaseMillis, 0));
            assertTrue(lock.isHeldByCurrentClient());
            WaitUtil.waitUtil(() -> lock.getLeaseRestMillis() <= leaseMillis / 2, tick(5000));
            lock.renew();
            assertTrue(lock.getLeaseRestMillis() > leaseMillis / 2, "renewal should extend the lease");

            long originalExpiryNanos = acquireNanos + TimeUnit.MILLISECONDS.toNanos(leaseMillis);
            WaitUtil.waitUtil(() -> System.nanoTime() - originalExpiryNanos
                    >= TimeUnit.MILLISECONDS.toNanos(tick(100)), tick(5000));
            assertTrue(lock.isHeldByCurrentClient(), "lock should remain held past its original expiry");
            assertTrue(lock.getLeaseRestMillis() > 0);

            DistributedLock other = client2.createLock(GROUP_ID, key);
            try {
                assertFalse(other.tryLock(leaseMillis, 0), "renewed lock must still block other clients");
            } finally {
                other.close();
            }
            lock.unlock();
            assertFalse(lock.isHeldByCurrentClient());
        } finally {
            lock.close();
        }
    }

    private static QueryStatusResp nodeStatus(ClusterValidator validator, int nodeId) {
        QueryStatusResp status = validator.queryNodeStatus(GROUP_ID, new int[]{nodeId}).get(nodeId);
        assertNotNull(status, "No status for node " + nodeId);
        return status;
    }

    private static BlockingQueue<WatchEvent> eventQueue(Map<String, BlockingQueue<WatchEvent>> eventQueues,
                                                        byte[] key) {
        return eventQueues.computeIfAbsent(new String(key, StandardCharsets.UTF_8), k -> new LinkedBlockingQueue<>());
    }

    private static WatchEvent awaitWatchEvent(BlockingQueue<WatchEvent> events, byte[] key, int state,
                                              byte[] value, long minRaftIndex) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(tick(20_000));
        List<String> seen = new ArrayList<>();
        while (System.nanoTime() - deadlineNanos < 0) {
            WatchEvent event = events.poll(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (event == null) {
                break;
            }
            if (event.groupId == GROUP_ID && event.state == state && event.raftIndex > minRaftIndex
                    && Arrays.equals(event.key, key) && Arrays.equals(event.value, value)) {
                return event;
            }
            seen.add(describe(event));
        }
        throw new AssertionError("Watch event not received: key=" + new String(key, StandardCharsets.UTF_8)
                + ", state=" + state + ", minRaftIndex=" + minRaftIndex + ", value="
                + (value == null ? "null" : new String(value, StandardCharsets.UTF_8)) + ", seen=" + seen);
    }

    private static String describe(WatchEvent event) {
        return "{groupId=" + event.groupId + ", raftIndex=" + event.raftIndex + ", state=" + event.state
                + ", key=" + new String(event.key, StandardCharsets.UTF_8) + ", value="
                + (event.value == null ? "null" : new String(event.value, StandardCharsets.UTF_8)) + "}";
    }

    private static byte[] key(String prefix, String name) {
        return bytes(prefix + "." + name);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
