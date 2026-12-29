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
import com.github.dtprj.dongting.dtkv.KvClientConfig;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static com.github.dtprj.dongting.test.Tick.tick;

/**
 * Concurrent KV write/read-back stress. Each thread owns one key and verifies every read-back.
 *
 * @author huangli
 */
public class KvRwStress {
    private static final DtLog log = DtLogs.getLogger(KvRwStress.class);
    private static final int MAX_SMALL_VALUE_SIZE = 4096;

    private KvRwStress() {
    }

    public static final class Config {
        private final int threadCount;
        private final int iterationsPerThread;
        private final long durationMillis;
        private final int largeValueMinSize;
        private final int largeValueMaxSize;
        private final int largeEvery;

        private Config(int threadCount, int iterationsPerThread, long durationMillis,
                       int largeValueMinSize, int largeValueMaxSize, int largeEvery) {
            if (threadCount <= 0) {
                throw new IllegalArgumentException("threadCount must be positive");
            }
            if (largeValueMinSize <= 0 || largeValueMaxSize > KvClientConfig.MAX_VALUE_SIZE
                    || largeValueMinSize > largeValueMaxSize) {
                throw new IllegalArgumentException("invalid largeValueSize range: "
                        + largeValueMinSize + ".." + largeValueMaxSize);
            }
            if (largeEvery <= 0) {
                throw new IllegalArgumentException("largeEvery must be positive");
            }
            this.threadCount = threadCount;
            this.iterationsPerThread = iterationsPerThread;
            this.durationMillis = durationMillis;
            this.largeValueMinSize = largeValueMinSize;
            this.largeValueMaxSize = largeValueMaxSize;
            this.largeEvery = largeEvery;
        }

        public static Config iterations(int threadCount, int iterationsPerThread,
                                        int largeValueMinSize, int largeValueMaxSize, int largeEvery) {
            if (iterationsPerThread <= 0) {
                throw new IllegalArgumentException("iterationsPerThread must be positive");
            }
            return new Config(threadCount, iterationsPerThread, 0,
                    largeValueMinSize, largeValueMaxSize, largeEvery);
        }

        public static Config duration(int threadCount, long durationMillis,
                                      int largeValueMinSize, int largeValueMaxSize, int largeEvery) {
            if (durationMillis <= 0) {
                throw new IllegalArgumentException("durationMillis must be positive");
            }
            return new Config(threadCount, 0, durationMillis,
                    largeValueMinSize, largeValueMaxSize, largeEvery);
        }
    }

    public static final class Result {
        public final byte[][] lastValues;
        public final long totalOperations;
        public final long totalBytes;

        private Result(byte[][] lastValues, long totalOperations, long totalBytes) {
            this.lastValues = lastValues;
            this.totalOperations = totalOperations;
            this.totalBytes = totalBytes;
        }
    }

    public static Result run(KvClient client, int groupId, byte[] rootDir, Config config) throws Exception {
        log.info("KV RW start: threads={}, iterations={}, durationMillis={}, largeValueSize={}..{}, largeEvery={}",
                config.threadCount, config.iterationsPerThread, config.durationMillis,
                config.largeValueMinSize, config.largeValueMaxSize, config.largeEvery);
        client.mkdir(groupId, rootDir);
        long deadlineNanos = config.iterationsPerThread > 0 ? 0
                : System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.durationMillis);
        byte[][] lastValues = new byte[config.threadCount][];
        AtomicLong totalOperations = new AtomicLong();
        AtomicLong totalBytes = new AtomicLong();
        long startNanos = System.nanoTime();
        ExecutorService executor = Executors.newFixedThreadPool(config.threadCount);
        try {
            List<Future<Void>> futures = new ArrayList<>(config.threadCount);
            for (int taskId = 0; taskId < config.threadCount; taskId++) {
                int id = taskId;
                futures.add(executor.submit(() -> {
                    runWorker(client, groupId, rootDir, config, deadlineNanos, id,
                            lastValues, totalOperations, totalBytes);
                    return null;
                }));
            }
            for (Future<Void> future : futures) {
                try {
                    future.get();
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof Error) {
                        throw (Error) cause;
                    }
                    if (cause instanceof Exception) {
                        throw (Exception) cause;
                    }
                    throw new RuntimeException(cause);
                }
            }
        } finally {
            executor.shutdownNow();
            try {
                if (!executor.awaitTermination(tick(5), TimeUnit.SECONDS)) {
                    log.warn("KV RW workers did not terminate");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        Result result = new Result(lastValues, totalOperations.get(), totalBytes.get());
        log.info("KV RW end: operations={}, bytes={}, elapsedMillis={}", result.totalOperations, result.totalBytes,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        return result;
    }

    private static void runWorker(KvClient client, int groupId, byte[] rootDir, Config config,
                                  long deadlineNanos, int taskId, byte[][] lastValues,
                                  AtomicLong totalOperations, AtomicLong totalBytes) {
        byte[] key = key(rootDir, taskId);
        String keyText = new String(key, StandardCharsets.UTF_8);
        int iteration = 0;
        byte[] lastValue = null;
        while (shouldContinue(config, iteration, deadlineNanos)) {
            int size = (iteration + 1) % config.largeEvery == 0
                    ? ThreadLocalRandom.current().nextInt(config.largeValueMinSize, config.largeValueMaxSize + 1)
                    : smallValueSize(taskId, iteration);
            byte[] value = buildValue(size, taskId, iteration);
            client.put(groupId, key, value);
            KvNode node = client.get(groupId, key);
            if (node == null) {
                throw new AssertionError("Missing key during read-back: " + keyText
                        + ", thread=" + taskId + ", iteration=" + iteration);
            }
            if (!Arrays.equals(value, node.data)) {
                throw new AssertionError("Read-back mismatch: " + keyText + ", thread=" + taskId
                        + ", iteration=" + iteration + ", expectedLength=" + value.length
                        + ", actualLength=" + (node.data == null ? -1 : node.data.length));
            }
            lastValue = value;
            totalOperations.incrementAndGet();
            totalBytes.addAndGet(size);
            iteration++;
        }
        lastValues[taskId] = lastValue;
    }

    private static boolean shouldContinue(Config config, int iteration, long deadlineNanos) {
        if (config.iterationsPerThread > 0) {
            return iteration < config.iterationsPerThread;
        }
        return System.nanoTime() - deadlineNanos < 0;
    }

    private static int smallValueSize(int taskId, int iteration) {
        return 1 + (int) ((taskId * 131L + iteration * 37L) % MAX_SMALL_VALUE_SIZE);
    }

    private static byte[] buildValue(int size, int taskId, int iteration) {
        byte[] value = new byte[size];
        int base = taskId * 131 + iteration * 17;
        for (int i = 0; i < size; i++) {
            value[i] = (byte) (base + i * 31);
        }
        return value;
    }

    public static byte[] key(byte[] rootDir, int taskId) {
        return (new String(rootDir, StandardCharsets.UTF_8) + "." + taskId).getBytes(StandardCharsets.UTF_8);
    }
}
