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
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.dtkv.KvResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Test class for distributed lock operations: tryLock, unlock, renewLock.
 *
 * @author huangli
 */
class KvLockTest {

    private KvImpl kv;
    private final Timestamp ts = new Timestamp();
    private long index = 1;
    private final ByteArray key = new ByteArray("lock1".getBytes());
    private final UUID owner1 = UUID.randomUUID();
    private final UUID owner2 = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        TtlManager tm = new TtlManager(ts, null);
        KvServerConfig c = new KvServerConfig();
        c.initMapCapacity = 16;
        kv = new KvImpl(null, tm, ts, 1, c);
    }

    private ByteArray subKey(UUID owner) {
        return KvServerUtil.buildLockKey(key, owner.getMostSignificantBits(), owner.getLeastSignificantBits());
    }

    private void initOpContext(UUID uuid, int bizType, long ttlMillis) {
        kv.opContext.init(bizType, uuid, ttlMillis, ts.wallClockMillis, ts.nanoTime);
    }

    private byte[] buildLockValue(long lockVersion, long leaseMillis) {
        return ByteBuffer.allocate(16).putLong(lockVersion).putLong(leaseMillis).array();
    }

    private int tryLock(UUID owner, long version, long leaseMillis, long waitMillis) {
        initOpContext(owner, DtKV.BIZ_TYPE_TRY_LOCK, waitMillis);
        return kv.tryLock(index++, key, buildLockValue(version, leaseMillis)).getBizCode();
    }

    private KvResult unlock(UUID owner, long version) {
        initOpContext(owner, DtKV.BIZ_TYPE_UNLOCK, 0);
        return kv.unlock(index++, key, version);
    }

    private int renew(UUID owner, long version) {
        initOpContext(owner, DtKV.BIZ_TYPE_RENEW_LOCK, 0);
        return kv.renewLock(index++, key, version).getBizCode();
    }

    @Test
    void testTryLockFirstTime() {
        assertEquals(KvCodes.SUCCESS, tryLock(owner1, 1, 5000, 0));
        KvNode dir = kv.get(key).getNode();
        assertTrue(dir.isDir());
        assertEquals(KvNode.FLAG_LOCK_MASK, dir.flag & KvNode.FLAG_LOCK_MASK);
        KvNodeHolder holder = kv.map.get(subKey(owner1));
        assertEquals(5000, holder.latest.ttlInfo.ttlMillis);
        assertEquals(owner1, holder.latest.ttlInfo.owner);

        assertEquals(KvCodes.SUCCESS, unlock(owner1, 1).getBizCode());
        assertNull(kv.map.get(subKey(owner1)));
        assertNull(kv.map.get(key));
        assertEquals(KvCodes.NOT_FOUND, unlock(owner1, 1).getBizCode());
        assertEquals(KvCodes.NOT_FOUND, renew(owner1, 1));
    }

    @Test
    void testTryLockByOther() {
        assertEquals(KvCodes.SUCCESS, tryLock(owner1, 1, 5000, 1000));
        assertEquals(KvCodes.LOCK_BY_OTHER, unlock(owner2, 1).getBizCode());
        assertEquals(KvCodes.LOCK_BY_OTHER, renew(owner2, 1));

        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 1, 5000, 2000));
        assertEquals(KvCodes.LOCK_BY_OTHER, renew(owner2, 1));
        assertEquals(KvCodes.LOCK_BY_OTHER, unlock(owner2, 1).getBizCode());
        assertNull(kv.map.get(subKey(owner2)));
        assertSame(kv.map.get(subKey(owner1)), kv.map.get(key).latest.peekNextOwner());
    }

    @Test
    void testTryLockBySelf() {
        long version = (1L << 32) + 1;
        assertEquals(KvCodes.SUCCESS, tryLock(owner1, 1, 5000, 1000));
        KvNodeHolder holder = kv.map.get(subKey(owner1));
        long oldTtlIndex = holder.latest.ttlInfo.raftIndex;
        assertEquals(KvCodes.LOCK_BY_SELF, tryLock(owner1, version, 6000, 2000));
        KvNodeEx acquired = holder.latest;
        TtlInfo ttl = acquired.ttlInfo;
        assertEquals(6000, ttl.ttlMillis);
        assertArrayEquals(buildLockValue(version, 6000), acquired.data);

        assertEquals(KvCodes.LOCK_BY_SELF, tryLock(owner1, version, 6000, 2000));
        assertEquals(KvCodes.NOT_OWNER, tryLock(owner1, 1, 5000, 1000));
        assertEquals(KvCodes.NOT_OWNER, renew(owner1, 1));
        assertEquals(KvCodes.NOT_OWNER, unlock(owner1, 1).getBizCode());
        initOpContext(owner1, DtKV.BIZ_TYPE_UPDATE_TTL, 1000);
        assertEquals(KvCodes.IS_LOCK_NODE, kv.updateTtl(index++, holder.key).getBizCode());
        initOpContext(null, DtKV.BIZ_TYPE_EXPIRE, 0);
        assertEquals(KvCodes.TTL_INDEX_MISMATCH, kv.expire(index++, holder.key, oldTtlIndex).getBizCode());
        assertSame(acquired, holder.latest);
        assertSame(ttl, acquired.ttlInfo);
        // A request cannot override the duration of the current acquisition.
        initOpContext(owner1, DtKV.BIZ_TYPE_RENEW_LOCK, 1000);
        assertEquals(KvCodes.SUCCESS, kv.renewLock(index++, key, version).getBizCode());
        assertEquals(6000, acquired.ttlInfo.ttlMillis);
        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 1, 5000, 0));
        assertNull(kv.map.get(subKey(owner2)));
    }

    @Test
    void testTryLockParentNotExists() {
        initOpContext(owner1, DtKV.BIZ_TYPE_TRY_LOCK, 1000);
        KvResult r = kv.tryLock(index++, new ByteArray("parent.lock1".getBytes()), buildLockValue(1, 5000));
        assertEquals(KvCodes.PARENT_DIR_NOT_EXISTS, r.getBizCode());
    }

    @Test
    void testTryLockValueValidation() {
        byte[] value = buildLockValue(1, 5000);
        assertTrue(KvImpl.validLockValue(value, true));
        assertFalse(KvImpl.validLockValue(null, true));
        assertFalse(KvImpl.validLockValue(new byte[8], true));
        assertFalse(KvImpl.validLockValue(buildLockValue(0, 5000), true));
        assertFalse(KvImpl.validLockValue(value, false));
        assertFalse(KvImpl.validLockValue(ByteBuffer.allocate(8).putLong(-1).array(), false));
        assertNull(KvImpl.checkTtl(1000, value));
        assertNotNull(KvImpl.checkTtl(6000, value));
    }

    @Test
    void testUnlockWithWaitingQueue() {
        kv.maxKeySize = key.length;
        assertEquals(KvCodes.SUCCESS, tryLock(owner1, 1, 5000, 1000));
        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 1, 5000, 1000));
        KvNodeHolder waiter = kv.map.get(subKey(owner2));
        long createIndex = waiter.latest.createIndex;
        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 2, 6000, 2000));
        assertEquals(createIndex, waiter.latest.createIndex);
        TtlInfo waiting = waiter.latest.ttlInfo;
        assertEquals(2000, waiting.ttlMillis);

        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 2, 6000, 2000));
        assertEquals(KvCodes.NOT_OWNER, tryLock(owner2, 1, 5000, 1000));
        assertEquals(KvCodes.NOT_OWNER, unlock(owner2, 1).getBizCode());
        assertEquals(KvCodes.LOCK_BY_OTHER, tryLock(owner2, 3, 5000, 0));
        assertSame(waiting, waiter.latest.ttlInfo);

        // The leader's wall clock jumped by a minute, but the waiter only waited 10 ms.
        kv.opContext.init(DtKV.BIZ_TYPE_UNLOCK, owner1, 0, ts.wallClockMillis + 60_000, ts.nanoTime + 10_000_000L);
        KvImpl.KvResultWithNewOwnerInfo r = (KvImpl.KvResultWithNewOwnerInfo) kv.unlock(index++, key, 1);
        assertEquals(KvCodes.SUCCESS, r.getBizCode());
        assertNull(kv.map.get(subKey(owner1)));
        assertSame(waiter.latest, r.newOwner);
        assertEquals(owner2, r.newOwner.ttlInfo.owner);
        assertEquals(6000, r.newOwner.ttlInfo.ttlMillis);
        assertArrayEquals(buildLockValue(2, 6000), r.newOwner.data);
        assertEquals(9_000_000L, r.newOwnerServerSideWaitNanos);
        long renewalIndex = index;
        assertEquals(KvCodes.SUCCESS, renew(owner2, 2));
        assertEquals(renewalIndex, waiter.latest.ttlInfo.raftIndex);
        assertEquals(6000, waiter.latest.ttlInfo.ttlMillis);

        initOpContext(null, DtKV.BIZ_TYPE_EXPIRE, 0);
        assertEquals(KvCodes.SUCCESS, kv.expire(index++, waiter.key, renewalIndex).getBizCode());
        assertNull(kv.map.get(key));
    }

    @Test
    void testRenewOnNonLockNode() {
        initOpContext(owner1, DtKV.BIZ_TYPE_PUT, 0);
        kv.put(index++, key, "value".getBytes());
        assertEquals(KvCodes.NOT_LOCK_NODE, renew(owner1, 1));
    }
}
