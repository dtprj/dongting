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

import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

/**
 * Validator for write-then-read consistency (Read Your Writes).
 * A verification is counted only after the written value has been read back unchanged.
 *
 * @author huangli
 */
public class StressRwValidator implements Runnable {
    private static final DtLog log = DtLogs.getLogger(StressRwValidator.class);
    public static final String PREFIX = "StressIT_WR";

    private final int threadId;
    private final int groupId;
    private final int keySpace;
    private final KvClient client;
    private final StressState state;
    private final StressStats stats;
    private final Random random;

    public StressRwValidator(int groupId, int threadId, int keySpace, KvClient client,
                             StressState state, long seed) {
        this.threadId = threadId;
        this.groupId = groupId;
        this.keySpace = keySpace;
        this.client = client;
        this.state = state;
        this.stats = state.getStats();
        this.random = new Random(seed + threadId * 31L + 1);

        String dir = PREFIX + "." + threadId;
        client.mkdir(groupId, PREFIX.getBytes(StandardCharsets.UTF_8));
        client.mkdir(groupId, dir.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void run() {
        try {
            log.info("WriteReadValidator-{} started", threadId);
            while (!state.isStopRequested()) {
                runOneVerification();
            }
            log.info("WriteReadValidator-{} stopped", threadId);
        } catch (InterruptedException e) {
            log.debug("WriteReadValidator-{} interrupted", threadId);
        } catch (Throwable e) {
            state.fail("WriteReadValidator-" + threadId + " failed", e);
        }
    }

    private void runOneVerification() throws InterruptedException {
        int keyIndex = random.nextInt(keySpace);
        byte[] key = makeKey(String.valueOf(keyIndex));

        byte[] value = new byte[random.nextInt(2047) + 1];
        random.nextBytes(value);

        try {
            client.put(groupId, key, value);
        } catch (Exception e) {
            if (state.handleTransient("WriteReadValidator-" + threadId + " put", groupId, e)) {
                Thread.sleep(100);
            }
            return;
        }

        KvNode node;
        try {
            node = client.get(groupId, key);
        } catch (Exception e) {
            if (state.handleTransient("WriteReadValidator-" + threadId + " get", groupId, e)) {
                Thread.sleep(100);
            }
            return;
        }

        String keyStr = new String(key, StandardCharsets.UTF_8);
        if (node == null) {
            state.fail("WriteReadValidator-" + threadId + " VIOLATION: key " + keyStr
                    + " not found after successful write");
            return;
        }
        if (node.data == null) {
            state.fail("WriteReadValidator-" + threadId + " VIOLATION: key " + keyStr
                    + " found but data is null after successful write");
            return;
        }
        if (!Arrays.equals(value, node.data)) {
            state.fail("WriteReadValidator-" + threadId + " VIOLATION: key " + keyStr
                    + " data differs after successful write, expectedLength=" + value.length
                    + ", actualLength=" + node.data.length);
            return;
        }
        stats.rwVerify.increment();
    }

    private byte[] makeKey(String suffix) {
        String key = PREFIX + "." + threadId + "." + suffix;
        return key.getBytes(StandardCharsets.UTF_8);
    }
}
