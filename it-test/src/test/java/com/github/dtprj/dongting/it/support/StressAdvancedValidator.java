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

import com.github.dtprj.dongting.codec.DecoderCallbackCreator;
import com.github.dtprj.dongting.dtkv.DistributedLock;
import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvException;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.dtkv.KvReq;
import com.github.dtprj.dongting.dtkv.KvResult;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.net.Commands;
import com.github.dtprj.dongting.net.EncodableBodyWritePacket;
import com.github.dtprj.dongting.raft.RaftClient;
import org.junit.jupiter.api.Assertions;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static java.util.stream.Collectors.toList;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Validates complex directories, temporary nodes and locks of dtkv.
 * A verification is counted only after a complete create-check-remove round.
 *
 * @author huangli
 */
@SuppressWarnings("BusyWait")
public class StressAdvancedValidator implements Runnable {

    private static final DtLog log = DtLogs.getLogger(StressAdvancedValidator.class);

    private static final int MAX_DEPTH = 4;
    private static final int MAX_CHILDREN = 4;

    private final int groupId;
    private final long leaseMillis;
    private final StressState state;
    private final StressStats stats;
    private final KvClient client;
    private final Random random;

    private static final String PREFIX = "StressAdvancedValidator";
    public static final UUID CLIENT_ID = new UUID(4574397593475L, 1);

    private long round = 1;

    public StressAdvancedValidator(int groupId, long leaseMillis, KvClient client,
                                   StressState state, long seed) {
        this.groupId = groupId;
        this.leaseMillis = leaseMillis;
        this.state = state;
        this.stats = state.getStats();
        this.client = client;
        this.random = new Random(seed + 0x5A5A5A5AL);
        client.getWatchManager().setListener(event -> stats.watchEvents.increment());
        client.mkdir(groupId, PREFIX.getBytes());
    }

    @Override
    public void run() {
        try {
            log.info("StressAdvancedValidator started");
            clearResidualData();
            addWatchesForAllPossibleKeys();
            while (!state.isStopRequested()) {
                if (!runOnce()) {
                    break;
                }
                stats.advancedVerify.increment();
                round++;
            }
            log.info("StressAdvancedValidator stopped");
        } catch (InterruptedException e) {
            log.debug("StressAdvancedValidator interrupted");
        } catch (Throwable e) {
            state.fail("StressAdvancedValidator failed", e);
        }
    }

    private void clearResidualData() {
        clearDirRecursive(PREFIX.getBytes());
        log.info("Residual data cleared");
    }

    /**
     * Recursively clear directory contents. Throws exception on any error.
     */
    private void clearDirRecursive(byte[] dirKey) {
        List<KvResult> children;
        try {
            children = client.list(groupId, dirKey, KvClientConfig.MAX_BATCH_ITEMS);
        } catch (KvException e) {
            if (e.getCode() == KvCodes.NOT_FOUND || e.getCode() == KvCodes.PARENT_NOT_DIR) {
                return;
            }
            throw e;
        }

        for (KvResult child : children) {
            byte[] childKey = concatKey(dirKey, child.getKeyInDir().getData());
            boolean isDir = child.getNode().isDir();
            boolean isLock = (child.getNode().flag & KvNode.FLAG_LOCK_MASK) != 0;

            if (isDir && !isLock) {
                clearDirRecursive(childKey);
            }

            if (isLock) {
                log.debug("unlock... {}", new String(childKey));
                clearResidualLock(client, groupId, childKey, CLIENT_ID);
            } else {
                log.debug("remove... {}", new String(childKey));
                client.remove(groupId, childKey);
            }
        }
    }

    // Only before the first acquisition: stress clients reuse their handshake UUID across runs.
    static void clearResidualLock(KvClient client, int groupId, byte[] key, UUID uuid) {
        byte[] subKey = concatKey(key, uuid.toString().replace("-", "").getBytes());
        KvNode node = client.get(groupId, subKey);
        if (node == null) {
            return;
        }
        assertEquals(16, node.data.length);
        int offset = KvReq.OFFSET_LOCK_VERSION;
        KvReq req = new KvReq(groupId, key, Arrays.copyOfRange(node.data, offset, offset + Long.BYTES));
        RaftClient raft = client.getRaftClient();
        int code = raft.sendRequest(groupId, new EncodableBodyWritePacket(Commands.DTKV_UNLOCK, req),
                DecoderCallbackCreator.VOID_DECODE_CALLBACK_CREATOR, raft.createDefaultTimeout()).bizCode;
        if (code != KvCodes.SUCCESS && code != KvCodes.LOCK_BY_OTHER && code != KvCodes.NOT_FOUND) {
            throw new KvException(code);
        }
    }

    private void addWatchesForAllPossibleKeys() {
        ArrayList<byte[]> allKeys = new ArrayList<>();
        generateKeys(PREFIX.getBytes(), 0, allKeys);
        client.getWatchManager().addWatch(groupId, allKeys.toArray(new byte[0][]));
        log.info("All possible keys added to watch");
    }

    private void generateKeys(byte[] key, int depth, ArrayList<byte[]> allKeys) {
        allKeys.add(key);
        if (depth < MAX_DEPTH) {
            for (int j = 0; j < MAX_CHILDREN; j++) {
                generateKeys(concatKey(key, String.valueOf(j).getBytes()), depth + 1, allKeys);
            }
        }
    }

    private boolean runOnce() throws InterruptedException {
        TestNode root = new TestNode(TestNode.TYPE_DIR, 0, false, PREFIX.getBytes());
        ArrayDeque<TestNode> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            TestNode p = queue.pop();
            if (p.depth >= MAX_DEPTH) {
                continue;
            }
            for (int i = 0; i < MAX_CHILDREN; i++) {
                TestNode child = p.createChild(i);
                if (remoteCreateChild(child)) {
                    if (child.isDirOrTmpDir()) {
                        queue.add(child);
                    }
                } else {
                    child.writeFail = true;
                    break;
                }
            }
        }

        check(root);

        ArrayDeque<TestNode> stack = new ArrayDeque<>();
        ArrayDeque<TestNode> output = new ArrayDeque<>();
        stack.push(root);
        while (!stack.isEmpty()) {
            TestNode current = stack.pop();
            output.push(current);
            if (current.isDirOrTmpDir()) {
                for (TestNode child : current.children) {
                    stack.push(child);
                }
            }
        }
        while (!output.isEmpty()) {
            TestNode current = output.pop();
            if (current != root) {
                remoteRemoveChild(current);
            }
        }
        return !state.isStopRequested();
    }

    private void check(TestNode dir) throws InterruptedException {
        if (dir.writeFail) {
            return;
        }
        while (true) {
            if (state.isStopRequested()) {
                return;
            }
            List<KvResult> remoteList;
            List<byte[]> subFullKeys;
            List<KvNode> batchGetResults;
            try {
                KvNode n = client.get(groupId, dir.fullKey);
                if (n == null) {
                    if (dir.tempDirOrUnderTempDir) {
                        return;
                    }
                    state.fail("StressAdvancedValidator dir not found: " + new String(dir.fullKey));
                    return;
                }
                assertTrue(n.isDir());
                assertEquals(0, (n.flag & KvNode.FLAG_LOCK_MASK));

                remoteList = client.list(groupId, dir.fullKey, KvClientConfig.MAX_BATCH_ITEMS);

                subFullKeys = dir.children.stream().map(node -> node.fullKey).collect(toList());
                batchGetResults = client.batchGet(groupId, subFullKeys);
                assertEquals(dir.children.size(), batchGetResults.size());
            } catch (Exception e) {
                if (isTempGone(dir, e)) {
                    return;
                }
                if (state.handleTransient("StressAdvancedValidator check", groupId, e)) {
                    Thread.sleep(50);
                    continue;
                }
                return;
            }

            for (KvResult result : remoteList) {
                byte[] fullKey = concatKey(dir.fullKey, result.getKeyInDir().getData());
                boolean expected = false;
                for (TestNode child : dir.children) {
                    if (!child.writeFail && Arrays.equals(child.fullKey, fullKey)) {
                        expected = true;
                        break;
                    }
                }
                if (!expected) {
                    state.fail("StressAdvancedValidator unexpected child: " + new String(fullKey)
                            + ", round=" + round);
                    return;
                }
            }

            for (int i = 0; i < dir.children.size(); i++) {
                TestNode child = dir.children.get(i);
                if (child.writeFail) {
                    continue;
                }
                boolean shouldHasLockBit = child.type == TestNode.TYPE_LOCK;
                boolean shouldHasDirBit = child.isDirOrTmpDir() | shouldHasLockBit;
                boolean maybeExpired = child.tempDirOrUnderTempDir || child.type == TestNode.TYPE_TEMP_VALUE;
                KvNode nodeInList = remoteList.stream()
                        .filter(node -> Arrays.equals(concatKey(dir.fullKey, node.getKeyInDir().getData()), child.fullKey))
                        .findFirst()
                        .map(KvResult::getNode)
                        .orElse(null);
                String failMsg = "round " + round + " " + new String(child.fullKey) + " check fail";
                if (maybeExpired) {
                    if (nodeInList != null) {
                        assertEquals(shouldHasDirBit, nodeInList.isDir(), failMsg);
                        assertEquals(shouldHasLockBit, (nodeInList.flag & KvNode.FLAG_LOCK_MASK) != 0, failMsg);
                    }
                } else {
                    assertNotNull(nodeInList);
                    assertEquals(shouldHasDirBit, nodeInList.isDir(), failMsg);
                    assertEquals(shouldHasLockBit, (nodeInList.flag & KvNode.FLAG_LOCK_MASK) != 0, failMsg);
                }

                KvNode nodeInBatchGet = batchGetResults.get(i);
                if (maybeExpired) {
                    if (nodeInBatchGet != null) {
                        assertArrayEquals(child.fullKey, subFullKeys.get(i));
                        assertEquals(shouldHasDirBit, nodeInBatchGet.isDir(), failMsg);
                        assertEquals(shouldHasLockBit, (nodeInBatchGet.flag & KvNode.FLAG_LOCK_MASK) != 0, failMsg);
                    }
                } else {
                    assertNotNull(nodeInBatchGet);
                    assertArrayEquals(child.fullKey, subFullKeys.get(i));
                    assertEquals(shouldHasDirBit, nodeInBatchGet.isDir(), failMsg);
                    assertEquals(shouldHasLockBit, (nodeInBatchGet.flag & KvNode.FLAG_LOCK_MASK) != 0, failMsg);
                }

                if (child.isDirOrTmpDir() && !shouldHasLockBit && (nodeInList != null || !child.tempDirOrUnderTempDir)) {
                    check(child);
                }
            }
            return;
        }
    }

    private boolean isTempGone(TestNode node, Exception e) {
        if (!node.tempDirOrUnderTempDir) {
            return false;
        }
        return isExpiredError(e);
    }

    private boolean isExpiredError(Exception e) {
        if (!(e instanceof KvException)) {
            return false;
        }
        int code = ((KvException) e).getCode();
        return code == KvCodes.PARENT_DIR_NOT_EXISTS || code == KvCodes.NOT_FOUND;
    }

    private boolean remoteCreateChild(TestNode child) throws InterruptedException {
        boolean lockCreated = false;
        while (!state.isStopRequested()) {
            switch (child.type) {
                case TestNode.TYPE_DIR:
                    try {
                        client.mkdir(groupId, child.fullKey);
                        return true;
                    } catch (Exception e) {
                        if (isTempGone(child, e)) {
                            return false;
                        }
                        if (state.handleTransient("StressAdvancedValidator create dir", groupId, e)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return false;
                    }
                case TestNode.TYPE_VALUE:
                    try {
                        client.put(groupId, child.fullKey, child.fullKey);
                        return true;
                    } catch (Exception e) {
                        if (isTempGone(child, e)) {
                            return false;
                        }
                        if (state.handleTransient("StressAdvancedValidator create value", groupId, e)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return false;
                    }
                case TestNode.TYPE_TEMP_DIR:
                    try {
                        client.makeTempDir(groupId, child.fullKey, leaseMillis);
                        return true;
                    } catch (Exception e) {
                        if (isTempGone(child, e)) {
                            return false;
                        }
                        if (state.handleTransient("StressAdvancedValidator create temp dir", groupId, e)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return false;
                    }
                case TestNode.TYPE_TEMP_VALUE:
                    try {
                        client.putTemp(groupId, child.fullKey, child.fullKey, leaseMillis);
                        return true;
                    } catch (Exception e) {
                        if (isTempGone(child, e)) {
                            return false;
                        }
                        if (state.handleTransient("StressAdvancedValidator create temp value", groupId, e)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return false;
                    }
                case TestNode.TYPE_LOCK:
                    if (!lockCreated) {
                        child.lock = client.createLock(groupId, child.fullKey);
                        lockCreated = true;
                    }
                    try {
                        child.lock.tryLock(leaseMillis, 0);
                        return true;
                    } catch (Exception e) {
                        if (isTempGone(child, e)) {
                            return false;
                        }
                        if (state.handleTransient("StressAdvancedValidator lock", groupId, e)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return false;
                    }
                default:
                    throw new IllegalStateException();
            }
        }
        return false;
    }

    private void remoteRemoveChild(TestNode child) throws InterruptedException {
        if (child.writeFail) {
            return;
        }
        while (!state.isStopRequested()) {
            switch (child.type) {
                case TestNode.TYPE_DIR:
                case TestNode.TYPE_TEMP_DIR:
                case TestNode.TYPE_VALUE:
                case TestNode.TYPE_TEMP_VALUE:
                    try {
                        client.remove(groupId, child.fullKey);
                        return;
                    } catch (Exception e) {
                        if (isTempGone(child, e) || (child.type == TestNode.TYPE_TEMP_VALUE && isExpiredError(e))) {
                            return;
                        }
                        if (state.handleTransient("StressAdvancedValidator remove", groupId, e,
                                KvCodes.NOT_FOUND, KvCodes.PARENT_DIR_NOT_EXISTS)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return;
                    }
                case TestNode.TYPE_LOCK:
                    try {
                        child.lock.unlock();
                    } catch (Exception e) {
                        if (isNotOwner(e)) {
                            child.lock.close();
                            return;
                        }
                        if (state.handleTransient("StressAdvancedValidator unlock", groupId, e,
                                KvCodes.NOT_OWNER)) {
                            Thread.sleep(50);
                            continue;
                        }
                        return;
                    }
                    Assertions.assertFalse(child.lock.isHeldByCurrentClient());
                    child.lock.close();
                    return;
                default:
                    throw new IllegalStateException();
            }
        }
    }

    private static boolean isNotOwner(Exception e) {
        return e instanceof KvException && ((KvException) e).getCode() == KvCodes.NOT_OWNER;
    }

    private static byte[] concatKey(byte[] parent, byte[] child) {
        byte[] bs = new byte[parent.length + child.length + 1];
        System.arraycopy(parent, 0, bs, 0, parent.length);
        bs[parent.length] = '.';
        System.arraycopy(child, 0, bs, parent.length + 1, child.length);
        return bs;
    }

    private class TestNode {
        static final int TYPE_DIR = 1;
        static final int TYPE_VALUE = 2;
        static final int TYPE_TEMP_DIR = 3;
        static final int TYPE_TEMP_VALUE = 4;
        static final int TYPE_LOCK = 5;
        final int type;
        final int depth;
        final boolean tempDirOrUnderTempDir;
        final byte[] fullKey;

        DistributedLock lock;
        boolean writeFail;

        final ArrayList<TestNode> children;

        private TestNode(int type, int depth, boolean tempDirOrUnderTempDir, byte[] fullKey) {
            this.type = type;
            this.depth = depth;
            this.tempDirOrUnderTempDir = tempDirOrUnderTempDir;
            this.fullKey = fullKey;
            if (isDirOrTmpDir()) {
                children = new ArrayList<>();
            } else {
                children = null;
            }
        }

        public boolean isDirOrTmpDir() {
            return type == TYPE_DIR || type == TYPE_TEMP_DIR;
        }

        public TestNode createChild(int childIndex) {
            if (!isDirOrTmpDir()) {
                throw new IllegalStateException("not a dir");
            }
            int subType = nextSubType();
            TestNode child = new TestNode(subType, depth + 1,
                    tempDirOrUnderTempDir || subType == TYPE_TEMP_DIR,
                    concatKey(fullKey, String.valueOf(childIndex).getBytes()));
            children.add(child);
            return child;
        }

        private int nextSubType() {
            int x = random.nextInt(100);
            if (depth >= MAX_DEPTH - 1) {
                if (tempDirOrUnderTempDir) {
                    return TYPE_VALUE;
                } else {
                    if (x < 50) {
                        return TYPE_VALUE;
                    } else if (x < 75) {
                        return TYPE_TEMP_VALUE;
                    } else {
                        return TYPE_LOCK;
                    }
                }
            } else {
                if (tempDirOrUnderTempDir) {
                    if (x < 80) {
                        return TYPE_DIR;
                    } else {
                        return TYPE_VALUE;
                    }
                } else {
                    if (x < 60) {
                        return TYPE_DIR;
                    } else if (x < 70) {
                        return TYPE_TEMP_DIR;
                    } else if (x < 80) {
                        return TYPE_VALUE;
                    } else if (x < 90) {
                        return TYPE_TEMP_VALUE;
                    } else {
                        return TYPE_LOCK;
                    }
                }
            }
        }
    }
}
