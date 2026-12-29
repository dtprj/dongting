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

import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtmq.MqClient;
import com.github.dtprj.dongting.it.support.BenchmarkProcessManager;
import com.github.dtprj.dongting.it.support.BenchmarkProcessManager.BenchmarkConfig;
import com.github.dtprj.dongting.it.support.BenchmarkProcessManager.BenchmarkProcessInfo;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.ProcessInfo;
import com.github.dtprj.dongting.it.support.ClusterValidator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.it.support.FaultInjector;
import com.github.dtprj.dongting.it.support.ItUtil;
import com.github.dtprj.dongting.it.support.StressAdvancedValidator;
import com.github.dtprj.dongting.it.support.StressClients;
import com.github.dtprj.dongting.it.support.StressLockValidator;
import com.github.dtprj.dongting.it.support.StressMqValidator;
import com.github.dtprj.dongting.it.support.StressRwValidator;
import com.github.dtprj.dongting.it.support.StressState;
import com.github.dtprj.dongting.it.support.StressStats;
import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.test.TestDir;
import com.github.dtprj.dongting.test.Tick;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTKV;
import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTMQ;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stress test for linearizability with optional fault injection and background load.
 *
 * @author huangli
 */
@SuppressWarnings("BusyWait")
public class StressIT {
    private static final DtLog log = DtLogs.getLogger(StressIT.class);

    // Test configuration
    private static final long DEFAULT_RUN_SECONDS = 30;
    private static final int WRITE_READ_VALIDATOR_THREADS = 2;
    private static final int LOCK_VALIDATORS = 2;
    private static final int VALIDATOR_KEY_SPACE = 10000;
    private static final int BACKGROUND_MAX_PENDING = 200;
    private static final long MANUAL_LOCK_LEASE_MILLIS = 45000;
    private static final long AUTO_RENEWAL_LEASE_MILLIS = 10000;
    private static final long TEMP_NODE_TTL_MILLIS = 45000;

    private static final int PROGRESS_STALL_SECONDS = 30;
    private static final int BENCHMARK_STALL_SECONDS = 30;
    private static final int BENCHMARK_DURATION_MARGIN_SECONDS = 60;
    private static final int LIFECYCLE_GRACE_SECONDS = 150;
    private static final int HEALTH_CHECK_INTERVAL_SECONDS = 10;
    private static final int HEALTH_CHECK_TIMEOUT_SECONDS = 5;
    private static final int FINAL_HEALTH_TIMEOUT_SECONDS = 30;
    private static final int NODE_STOP_TIMEOUT_SECONDS = 30;
    private static final int INJECTOR_JOIN_TIMEOUT_SECONDS = 120;
    private static final int VALIDATOR_JOIN_TIMEOUT_SECONDS = 90;
    private static final int VALIDATOR_INTERRUPT_JOIN_SECONDS = 15;

    // Cluster configuration
    private static final int KV_GROUP_ID = 1;
    private static final int MQ_GROUP_ID = 2;
    private static final int[] GROUP_IDS = {KV_GROUP_ID, MQ_GROUP_ID};
    private static final String[] GROUP_STATE_MACHINES = {DTKV, DTMQ};
    private static final int DEFAULT_MQ_RETENTION_MINUTES = 10;
    private static final int[] MEMBER_IDS = {1, 2, 3};
    public static final int[] ALL_NODE_IDS = {1, 2, 3, 4};
    public static final int OBSERVER_ID = 4;

    private StressState state;
    private StressClients stressClients;
    private BootstrapProcessManager processManager;
    private BenchmarkProcessManager benchmarkManager;
    private ClusterValidator clusterValidator;
    private FaultInjector faultInjector;
    private BenchmarkProcessInfo putProcess;
    private BenchmarkProcessInfo getProcess;
    private final List<Thread> validatorThreads = new ArrayList<>();
    private ScheduledExecutorService scheduler;
    private Thread shutdownHook;
    private final AtomicBoolean shutdownStarted = new AtomicBoolean();

    private File baseDirFile;
    private boolean reuseTestDir;
    private boolean fullSize;
    private boolean mockFault;
    private boolean benchmark;
    private long duration;
    private int saveSnapshotSeconds;
    private int mqRetentionMinutes;
    private long benchmarkStartNanos;
    private boolean clusterStarted;
    private Thread testThread;
    private Thread lifecycleWatchdog;
    private final AtomicBoolean lifecycleDone = new AtomicBoolean();
    private long lastHealthCheckNanos;
    private long healthCheckCount;

    @Test
    void test() throws Exception {
        long duration = Long.parseLong(System.getProperty("duration", String.valueOf(DEFAULT_RUN_SECONDS)));
        if (duration < 0) {
            throw new IllegalArgumentException("duration must not be negative: " + duration);
        }
        boolean mockFault = booleanProperty("mockFault", false);
        boolean benchmark = booleanProperty("benchmark", false);
        boolean fullSize = booleanProperty("fullSize", true);
        boolean reuseTestDir = Boolean.parseBoolean(System.getProperty("reuseTestDir", "false"));
        long seed = Long.parseLong(System.getProperty("seed", String.valueOf(System.nanoTime())));
        String snapshotProperty = System.getProperty("saveSnapshotSeconds");
        int saveSnapshotSeconds = snapshotProperty == null ? -1 : Integer.parseInt(snapshotProperty);
        if (saveSnapshotSeconds == 0 || saveSnapshotSeconds < -1) {
            throw new IllegalArgumentException("saveSnapshotSeconds must be positive: " + saveSnapshotSeconds);
        }
        int mqRetentionMinutes = Integer.parseInt(System.getProperty("mqRetentionMinutes",
                String.valueOf(DEFAULT_MQ_RETENTION_MINUTES)));
        if (mqRetentionMinutes <= 0) {
            throw new IllegalArgumentException("mqRetentionMinutes must be positive: " + mqRetentionMinutes);
        }
        this.state = new StressState(seed);
        this.testThread = Thread.currentThread();
        if (duration > 0) {
            startLifecycleWatchdog(TimeUnit.SECONDS.toNanos(
                    duration + Tick.tick(LIFECYCLE_GRACE_SECONDS)));
        }
        try {
            runStressTest(duration, mockFault, benchmark, fullSize, reuseTestDir, saveSnapshotSeconds,
                    mqRetentionMinutes, seed);
        } finally {
            stopLifecycleWatchdog();
        }
        state.throwIfFailed();
    }

    private static boolean booleanProperty(String name, boolean defaultValue) {
        String value = System.getProperty(name);
        if (value == null) {
            return defaultValue;
        }
        return value.isEmpty() || "true".equalsIgnoreCase(value);
    }

    private void runStressTest(long seconds, boolean mockFault, boolean benchmark, boolean fullSize,
                               boolean reuseTestDir, int saveSnapshotSeconds, int mqRetentionMinutes,
                               long seed) throws Exception {
        this.duration = seconds;
        this.mockFault = mockFault;
        this.benchmark = benchmark;
        this.fullSize = fullSize;
        this.reuseTestDir = reuseTestDir;
        this.saveSnapshotSeconds = saveSnapshotSeconds;
        this.mqRetentionMinutes = mqRetentionMinutes;
        this.processManager = new BootstrapProcessManager();
        this.benchmarkManager = new BenchmarkProcessManager();
        this.clusterValidator = new ClusterValidator();
        this.stressClients = new StressClients();

        baseDirFile = reuseTestDir
                ? TestDir.createTestDirWithoutSuffix(StressIT.class.getSimpleName())
                : TestDir.createTestDir(StressIT.class.getSimpleName());
        Path baseDirPath = baseDirFile.toPath();

        log.info("=== Starting StressIT ===");
        log.info("Temp directory: {}", baseDirPath);
        log.info("Reuse test directory: {}, fullSize storage: {}, seed: {}", reuseTestDir, fullSize, seed);
        log.info("saveSnapshotSeconds override: {}", saveSnapshotSeconds > 0 ? saveSnapshotSeconds : "default");
        log.info("MQ retention minutes: {}", mqRetentionMinutes);
        log.info("Test duration: {}, mockFault: {}, benchmark: {}", seconds == 0 ? "FOREVER" : seconds + " seconds",
                mockFault, benchmark);
        log.info("Write-Read validators: {}, lock validators: {}", WRITE_READ_VALIDATOR_THREADS, LOCK_VALIDATORS);
        log.info("Manual lock lease: {}ms, auto-renewal lease: {}ms, temp node TTL: {}ms",
                MANUAL_LOCK_LEASE_MILLIS, AUTO_RENEWAL_LEASE_MILLIS, TEMP_NODE_TTL_MILLIS);

        shutdownHook = new Thread(() -> forceStopChildren("JVM shutdown"), "StressIT-ShutdownHook");
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        try {
            GroupDefinition kvGroup = ItUtil.withStressStorage(
                    new GroupDefinition(KV_GROUP_ID, DTKV, MEMBER_IDS, new int[0]), fullSize);
            kvGroup = ItUtil.withSnapshotSeconds(kvGroup, saveSnapshotSeconds);
            GroupDefinition mqGroup = ItUtil.withStressStorage(
                    new GroupDefinition(MQ_GROUP_ID, DTMQ, MEMBER_IDS, new int[0]), fullSize);
            mqGroup = ItUtil.withSnapshotSeconds(mqGroup, saveSnapshotSeconds)
                    .override("logRetentionMinutes", mqRetentionMinutes);
            List<ProcessConfig> configs = new ConfigFileGenerator.ClusterConfigBuilder(
                    ALL_NODE_IDS, MEMBER_IDS, baseDirPath, kvGroup, mqGroup).build();
            for (ProcessConfig config : configs) {
                if (!processManager.startNode(config, Tick.tick(10))) {
                    throw new IllegalStateException("Failed to start node " + config.nodeId);
                }
            }

            clusterValidator.initialize(MEMBER_IDS, KV_GROUP_ID);
            clusterValidator.addGroupInfo(MQ_GROUP_ID, MEMBER_IDS);
            faultInjector = new FaultInjector(GROUP_IDS, GROUP_STATE_MACHINES, MEMBER_IDS,
                    processManager, clusterValidator, state, baseDirPath, fullSize,
                    saveSnapshotSeconds, mqRetentionMinutes, seed);
            log.info("Fault injection interval: {} seconds", faultInjector.intervalSeconds());
            faultInjector.detectObserverStatus();

            int kvLeaderId = clusterValidator.waitForClusterConsistencyAutoDiscover(KV_GROUP_ID, Tick.tick(60));
            int mqLeaderId = clusterValidator.waitForClusterConsistencyAutoDiscover(MQ_GROUP_ID, Tick.tick(60));
            clusterStarted = true;
            log.info("Cluster ready, kvLeader={}, mqLeader={}", kvLeaderId, mqLeaderId);

            startValidators(seed);

            if (benchmark) {
                startBenchmarkProcesses();
            }

            long workloadStart = System.nanoTime();
            long workloadEnd = seconds == 0 ? Long.MAX_VALUE
                    : workloadStart + TimeUnit.SECONDS.toNanos(seconds);

            if (mockFault) {
                faultInjector.start();
            }
            startMonitor();

            while (!state.isStopRequested() && !state.isFailed()) {
                if (duration > 0 && System.nanoTime() - workloadEnd >= 0) {
                    break;
                }
                Thread.sleep(1000);
                if (state.isStopRequested() || state.isFailed()) {
                    break;
                }
                monitorOnce();
            }
            if (!state.isFailed()) {
                log.info("Workload duration completed, groups={}, duration={}", Arrays.toString(GROUP_IDS),
                        seconds == 0 ? "FOREVER" : seconds + "s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            state.fail("StressIT interrupted", e);
        } catch (Throwable e) {
            state.fail("StressIT failed", e);
        } finally {
            if (state.isFailed()) {
                logFailureDiagnostics();
            }
            try {
                normalShutdown();
            } catch (Throwable e) {
                state.fail("StressIT shutdown failed", e);
            }
            if (scheduler != null) {
                scheduler.shutdownNow();
            }
            try {
                if (shutdownHook != null) {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                }
            } catch (IllegalStateException ignored) {
                // JVM shutdown is already running
            }
        }

        if (state.isFailed()) {
            state.throwIfFailed();
        }
        assertProgress();
        if (!reuseTestDir) {
            ItUtil.deleteDir(baseDirFile);
        }
    }

    private void startValidators(long seed) {
        for (int i = 0; i < WRITE_READ_VALIDATOR_THREADS; i++) {
            KvClient client = stressClients.createKvClient("StressRwValidator" + i, UUID.randomUUID(),
                    KV_GROUP_ID, MEMBER_IDS);
            StressRwValidator validator = new StressRwValidator(KV_GROUP_ID, i, VALIDATOR_KEY_SPACE,
                    client, state, seed);
            startValidatorThread(new Thread(validator, "StressRwValidator-" + i));
        }
        for (int i = 0; i < LOCK_VALIDATORS; i++) {
            KvClient client1 = stressClients.createKvClient("StressLockValidator" + i + "_1",
                    StressLockValidator.clientUuid(i, 1), KV_GROUP_ID, MEMBER_IDS);
            KvClient client2 = stressClients.createKvClient("StressLockValidator" + i + "_2",
                    StressLockValidator.clientUuid(i, 2), KV_GROUP_ID, MEMBER_IDS);
            StressLockValidator validator = new StressLockValidator(KV_GROUP_ID, i,
                    MANUAL_LOCK_LEASE_MILLIS, AUTO_RENEWAL_LEASE_MILLIS, client1, client2, state);
            startValidatorThread(new Thread(validator, "StressLockValidator-" + i));
        }
        KvClient advancedClient = stressClients.createKvClient("StressAdvancedValidator",
                StressAdvancedValidator.CLIENT_ID, KV_GROUP_ID, MEMBER_IDS);
        StressAdvancedValidator advancedValidator = new StressAdvancedValidator(KV_GROUP_ID,
                TEMP_NODE_TTL_MILLIS, advancedClient, state, seed);
        startValidatorThread(new Thread(advancedValidator, "StressAdvancedValidator"));
        MqClient mqClient = stressClients.createMqClient("StressMqValidator", UUID.randomUUID(),
                MQ_GROUP_ID, MEMBER_IDS);
        StressMqValidator mqValidator = new StressMqValidator(MQ_GROUP_ID, mqClient, state, seed);
        startValidatorThread(new Thread(mqValidator, "StressMqValidator"));
        log.info("All validators started");
    }

    private void startValidatorThread(Thread thread) {
        thread.setUncaughtExceptionHandler((t, e) -> state.fail("Uncaught exception in " + t.getName(), e));
        thread.start();
        validatorThreads.add(thread);
    }

    private void startBenchmarkProcesses() throws Exception {
        String servers = ItUtil.formatServiceServers(MEMBER_IDS);
        int maxPending = Integer.parseInt(System.getProperty("benchmarkMaxPending",
                String.valueOf(BACKGROUND_MAX_PENDING)));
        if (maxPending <= 0) {
            throw new IllegalArgumentException("benchmarkMaxPending must be positive: " + maxPending);
        }
        int benchDuration;
        if (duration == 0) {
            benchDuration = Integer.MAX_VALUE;
        } else {
            benchDuration = (int) Math.min(Integer.MAX_VALUE, duration + BENCHMARK_DURATION_MARGIN_SECONDS);
        }
        putProcess = startBenchmarkProcess("put", maxPending, servers, "benchmark-put", benchDuration);
        getProcess = startBenchmarkProcess("get", maxPending, servers, "benchmark-get", benchDuration);
        benchmarkStartNanos = System.nanoTime();
        log.info("Benchmark processes started, maxPending={}, duration={}s", maxPending, benchDuration);
    }

    private BenchmarkProcessInfo startBenchmarkProcess(String op, int maxPending, String servers,
                                                       String dirName, int benchDuration) throws Exception {
        File benchDir = new File(baseDirFile, dirName);
        if (!benchDir.exists() && !benchDir.mkdirs()) {
            throw new IllegalStateException("Failed to create benchmark directory: " + benchDir);
        }
        BenchmarkConfig config = new BenchmarkConfig(op, maxPending, 1, servers, KV_GROUP_ID, benchDir,
                benchDuration);
        return benchmarkManager.startBenchmark(config);
    }

    private void startMonitor() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "StressIT-Monitor");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(() -> {
            try {
                printTestReport();
            } catch (Throwable e) {
                state.fail("StressIT monitor report failed", e);
            }
        }, 60, 60, TimeUnit.SECONDS);
    }

    private void monitorOnce() throws InterruptedException {
        if (state.isFailed()) {
            return;
        }
        if (BugLog.getCount() != 0) {
            state.fail("Client BugLog: " + BugLog.getFirstError());
            return;
        }
        for (Thread thread : validatorThreads) {
            if (!thread.isAlive()) {
                state.fail("Validator thread exited: " + thread.getName());
                return;
            }
        }
        if (mockFault && faultInjector != null && !faultInjector.isAlive()) {
            state.fail("FaultInjector thread exited");
            return;
        }
        long now = System.nanoTime();
        long stallNanos = TimeUnit.SECONDS.toNanos(Tick.tick(PROGRESS_STALL_SECONDS));
        long faultEnd = state.getLastFaultEndNanos();
        if (!state.isInFaultWindow(KV_GROUP_ID)
                && checkStall(state.getStats().kvProgressCounters(), now, faultEnd, stallNanos)) {
            return;
        }
        if (!state.isInFaultWindow(MQ_GROUP_ID)
                && checkStall(state.getStats().mqProgressCounters(), now, faultEnd, stallNanos)) {
            return;
        }
        if (benchmark) {
            monitorBenchmarks(now);
        }
        periodicHealthCheck(now);
    }

    private boolean checkStall(List<StressStats.Counter> counters, long now, long faultEnd,
                               long stallNanos) {
        for (StressStats.Counter counter : counters) {
            long baseline = Math.max(counter.lastProgressNanos(), faultEnd);
            if (now - baseline > stallNanos) {
                state.fail("No progress for " + Tick.tick(PROGRESS_STALL_SECONDS)
                        + "s in " + counter.getName() + ", count=" + counter.get());
                return true;
            }
        }
        return false;
    }

    private void periodicHealthCheck(long now) {
        long intervalNanos = TimeUnit.SECONDS.toNanos(Tick.tick(HEALTH_CHECK_INTERVAL_SECONDS));
        if (now - lastHealthCheckNanos < intervalNanos) {
            return;
        }
        lastHealthCheckNanos = now;
        int[] nodeIds = runningNodeIds();
        if (nodeIds.length == 0) {
            return;
        }
        for (int groupId : GROUP_IDS) {
            Map<Integer, QueryStatusResp> statuses = clusterValidator.queryNodeStatus(groupId, nodeIds);
            for (Map.Entry<Integer, QueryStatusResp> entry : statuses.entrySet()) {
                String problem = terminalErrorProblem(groupId, entry.getKey(), entry.getValue());
                if (problem != null) {
                    state.fail("Periodic health check: " + problem);
                    return;
                }
            }
            if (!state.isInFaultWindow(groupId)) {
                try {
                    clusterValidator.waitForClusterConsistencyAutoDiscover(groupId,
                            Tick.tick(HEALTH_CHECK_TIMEOUT_SECONDS));
                } catch (Throwable e) {
                    boolean nearFault = state.isInFaultWindow(groupId)
                            || System.nanoTime() - state.getLastFaultEndNanos()
                            < TimeUnit.SECONDS.toNanos(Tick.tick(HEALTH_CHECK_TIMEOUT_SECONDS));
                    if (nearFault) {
                        log.info("Periodic health check failure ignored near fault window: {}", e.toString());
                    } else {
                        state.fail("Periodic health check failed, group=" + groupId, e);
                        return;
                    }
                }
            }
        }
        healthCheckCount++;
    }

    private int[] runningNodeIds() {
        List<Integer> ids = new ArrayList<>();
        for (ProcessInfo processInfo : processManager.getProcesses()) {
            if (processInfo.process.isAlive()) {
                ids.add(processInfo.config.nodeId);
            }
        }
        return ids.stream().mapToInt(Integer::intValue).toArray();
    }

    private static String terminalErrorProblem(int groupId, int nodeId, QueryStatusResp status) {
        if (status.nodeId != nodeId || status.groupId != groupId) {
            return "status identity mismatch, expected node=" + nodeId + ", group=" + groupId
                    + ", actual node=" + status.nodeId + ", group=" + status.groupId;
        }
        if (status.isInitFailed()) {
            return "node " + nodeId + " init failed, firstError=" + status.firstError;
        }
        if (status.isBug() || (status.firstError != null && !status.firstError.isBlank())) {
            return "node " + nodeId + " reported bug, firstError=" + status.firstError;
        }
        if (status.isFatalError()) {
            return "node " + nodeId + " reported fatal error, firstError=" + status.firstError;
        }
        return null;
    }

    private void monitorBenchmarks(long now) throws InterruptedException {
        BenchmarkProcessInfo[] infos = {putProcess, getProcess};
        for (BenchmarkProcessInfo info : infos) {
            if (info == null) {
                continue;
            }
            if (!info.process.isAlive()) {
                state.fail("Benchmark process exited unexpectedly: " + info.config.operation
                        + ", exitCode=" + info.process.exitValue());
                return;
            }
            try {
                benchmarkManager.pollProgress(info);
            } catch (Exception e) {
                state.fail("Failed to read benchmark progress: " + info.config.operation, e);
                return;
            }
            if (!state.isInFaultWindow(KV_GROUP_ID)) {
                long baseline = Math.max(Math.max(info.lastSuccessNanos, benchmarkStartNanos),
                        state.getLastFaultEndNanos());
                if (now - baseline > TimeUnit.SECONDS.toNanos(Tick.tick(BENCHMARK_STALL_SECONDS))) {
                    state.fail("Benchmark produced no successful operation for "
                            + Tick.tick(BENCHMARK_STALL_SECONDS) + "s: " + info.config.operation);
                    return;
                }
            }
        }
    }

    private void normalShutdown() throws InterruptedException {
        if (!shutdownStarted.compareAndSet(false, true)) {
            return;
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        log.info("Shutting down StressIT");
        boolean failedAtStart = state.isFailed();

        if (faultInjector != null) {
            faultInjector.requestStopScheduling();
            if (failedAtStart) {
                faultInjector.interrupt();
                joinUninterruptibly(faultInjector, TimeUnit.SECONDS.toNanos(Tick.tick(10)));
            } else {
                if (!joinUninterruptibly(faultInjector,
                        TimeUnit.SECONDS.toNanos(Tick.tick(INJECTOR_JOIN_TIMEOUT_SECONDS)))) {
                    state.fail("FaultInjector did not stop within "
                            + Tick.tick(INJECTOR_JOIN_TIMEOUT_SECONDS) + "s");
                    faultInjector.interrupt();
                    joinUninterruptibly(faultInjector, TimeUnit.SECONDS.toNanos(Tick.tick(10)));
                }
            }
        }

        state.requestStop();
        joinValidators();

        if (!state.isFailed() && clusterStarted) {
            finalHealthCheck();
        }

        closeClients();
        closeAdminClient();
        stopBenchmarks();
        stopNodes();
        if (state.isFailed()) {
            log.info("StressIT finished with failure");
        } else {
            log.info("StressIT finished successfully");
        }
        printTestReport();
    }

    private void joinValidators() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(VALIDATOR_JOIN_TIMEOUT_SECONDS));
        for (Thread thread : validatorThreads) {
            long remaining = deadline - System.nanoTime();
            if (remaining > 0) {
                joinUninterruptibly(thread, remaining);
            }
        }
        List<Thread> alive = new ArrayList<>();
        for (Thread thread : validatorThreads) {
            if (thread.isAlive()) {
                alive.add(thread);
            }
        }
        if (alive.isEmpty()) {
            return;
        }
        for (Thread thread : alive) {
            thread.interrupt();
        }
        for (Thread thread : alive) {
            joinUninterruptibly(thread, TimeUnit.SECONDS.toNanos(Tick.tick(VALIDATOR_INTERRUPT_JOIN_SECONDS)));
            if (thread.isAlive()) {
                state.fail("Validator thread did not stop: " + thread.getName());
            }
        }
    }

    private void finalHealthCheck() {
        for (int groupId : GROUP_IDS) {
            try {
                int leaderId = clusterValidator.waitForClusterConsistencyAutoDiscover(groupId,
                        Tick.tick(FINAL_HEALTH_TIMEOUT_SECONDS));
                log.info("Final health check passed, group={}, leader={}", groupId, leaderId);
            } catch (Throwable e) {
                state.fail("Final health check failed, group=" + groupId, e);
                return;
            }
        }
    }

    private void closeClients() {
        try {
            stressClients.closeAll();
        } catch (Throwable e) {
            state.fail("Failed to close stress clients", e);
        }
    }

    private void closeAdminClient() {
        try {
            clusterValidator.close();
        } catch (Throwable e) {
            state.fail("Failed to close cluster admin client", e);
        }
    }

    private void stopBenchmarks() {
        BenchmarkProcessInfo[] infos = {putProcess, getProcess};
        for (BenchmarkProcessInfo info : infos) {
            if (info == null) {
                continue;
            }
            try {
                boolean graceful = benchmarkManager.stopBenchmark(info);
                if (!graceful) {
                    log.warn("Benchmark {} required force stop", info.config.operation);
                }
                if (info.process.isAlive()) {
                    state.fail("Benchmark process still alive: " + info.config.operation);
                }
            } catch (Throwable e) {
                state.fail("Failed to stop benchmark process: " + info.config.operation, e);
            }
        }
    }

    private void stopNodes() {
        try {
            List<Integer> forcedNodes = processManager.stopAllNodes(Tick.tick(NODE_STOP_TIMEOUT_SECONDS));
            if (!forcedNodes.isEmpty()) {
                state.fail("Nodes did not stop gracefully: " + forcedNodes);
            }
            for (ProcessInfo processInfo : new ArrayList<>(processManager.getProcesses())) {
                processManager.forceStopNode(processInfo, true);
                state.fail("Node process still alive after shutdown: " + processInfo.config.nodeId);
            }
        } catch (Throwable e) {
            state.fail("Failed to stop cluster nodes", e);
        }
    }

    private void startLifecycleWatchdog(long timeoutNanos) {
        lifecycleWatchdog = new Thread(() -> {
            long deadline = System.nanoTime() + timeoutNanos;
            while (!lifecycleDone.get()) {
                long rest = deadline - System.nanoTime();
                if (rest <= 0) {
                    if (lifecycleDone.compareAndSet(false, true)) {
                        state.fail("StressIT lifecycle timeout after "
                                + TimeUnit.NANOSECONDS.toSeconds(timeoutNanos) + "s");
                        Thread testThread = this.testThread;
                        if (testThread != null) {
                            testThread.interrupt();
                        }
                        forceStopChildren("lifecycle timeout");
                    }
                    return;
                }
                try {
                    Thread.sleep(Math.min(1000, TimeUnit.NANOSECONDS.toMillis(rest) + 1));
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "StressIT-LifecycleWatchdog");
        lifecycleWatchdog.setDaemon(true);
        lifecycleWatchdog.start();
    }

    private void stopLifecycleWatchdog() {
        lifecycleDone.set(true);
        Thread watchdog = lifecycleWatchdog;
        if (watchdog == null) {
            return;
        }
        watchdog.interrupt();
        boolean interrupted = Thread.interrupted();
        try {
            watchdog.join(1000);
        } catch (InterruptedException e) {
            interrupted = true;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void forceStopChildren(String reason) {
        log.warn("{} detected, force stopping stress test children", reason);
        try {
            if (scheduler != null) {
                scheduler.shutdownNow();
            }
            if (faultInjector != null) {
                faultInjector.interrupt();
            }
            if (putProcess != null) {
                putProcess.process.destroyForcibly();
            }
            if (getProcess != null) {
                getProcess.process.destroyForcibly();
            }
            if (processManager != null) {
                for (ProcessInfo processInfo : new ArrayList<>(processManager.getProcesses())) {
                    processManager.forceStopNode(processInfo, false);
                }
            }
        } catch (Throwable e) {
            log.warn("Force cleanup on JVM shutdown failed", e);
        }
    }

    private boolean joinUninterruptibly(Thread thread, long timeoutNanos) {
        if (thread == null || !thread.isAlive()) {
            return true;
        }
        boolean interrupted = Thread.interrupted();
        long deadline = System.nanoTime() + timeoutNanos;
        try {
            while (thread.isAlive()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                try {
                    thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            return !thread.isAlive();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void assertProgress() {
        StressStats stats = state.getStats();
        assertTrue(stats.rwVerify.get() > 0, "No successful write-read verification");
        assertTrue(stats.advancedVerify.get() > 0, "No complete directory verification");
        assertTrue(stats.watchEvents.get() > 0, "No watch event received");
        assertTrue(stats.manualLockVerify.get() > 0, "No manual lock verification");
        assertTrue(stats.autoLockVerify.get() > 0, "No auto-renewal lock verification");
        assertTrue(stats.autoRenewal.get() > 0, "No auto-renewal observed, lock lease="
                + AUTO_RENEWAL_LEASE_MILLIS + "ms");
        assertTrue(stats.mqVerify.get() > 0, "No MQ message verified");
        assertTrue(stats.mqConfirmed.get() > 0, "No confirmed MQ message verified");
        if (benchmark) {
            assertTrue(putProcess != null && putProcess.successCount > 0, "No successful put benchmark operation");
            assertTrue(getProcess != null && getProcess.successCount > 0, "No successful get benchmark operation");
        }
        if (!mockFault) {
            assertEquals(0, stats.operationFailures.get(), "Unexpected tolerated operation failures without fault");
            assertEquals(0, stats.mqUncertainSent.get(), "Unexpected uncertain MQ sends without fault");
            assertEquals(0, faultInjector.totalInjectionCount(), "Fault injection must be disabled by default");
        }
        log.info("All progress assertions passed");
    }

    private void logFailureDiagnostics() {
        log.error("=== StressIT failure diagnostics, seed={} ===", state.getSeed());
        for (ProcessInfo processInfo : processManager.getProcesses()) {
            log.error("Process {} is alive: {}", processInfo.config.nodeId, processInfo.process.isAlive());
            log.error("Process {} logs:\n{}", processInfo.config.nodeId,
                    processManager.collectLogs(processInfo));
        }
        for (BenchmarkProcessInfo info : new BenchmarkProcessInfo[]{putProcess, getProcess}) {
            if (info != null) {
                log.error("Benchmark {} alive: {}, stdout: {}, stderr: {}",
                        info.config.operation, info.process.isAlive(), info.stdoutFile, info.stderrFile);
            }
        }
        log.error("=== End of failure diagnostics ===");
    }

    private void printTestReport() {
        if (state == null) {
            return;
        }
        StressStats stats = state.getStats();
        StringBuilder sb = new StringBuilder();
        sb.append("\n=== StressIT Test Report ===\n");
        sb.append("Duration: ").append(duration == 0 ? "FOREVER" : duration + "s")
                .append(", seed: ").append(state.getSeed())
                .append(", fullSize: ").append(fullSize)
                .append(", mqRetentionMinutes: ").append(mqRetentionMinutes)
                .append(", mockFault: ").append(mockFault)
                .append(", benchmark: ").append(benchmark)
                .append(", periodicHealthChecks: ").append(healthCheckCount).append('\n');
        sb.append("--- Verification Statistics ---\n");
        for (StressStats.Counter counter : stats.allCounters()) {
            sb.append("  - ").append(counter.getName()).append(": ").append(counter.get()).append('\n');
        }
        sb.append("  - tolerated operation failures: ").append(stats.operationFailures.get()).append('\n');
        sb.append("  - uncertain MQ sends: ").append(stats.mqUncertainSent.get())
                .append(", uncertain MQ observed: ").append(stats.mqUncertainObserved.get()).append('\n');
        if (faultInjector != null) {
            sb.append("--- Fault Injection Statistics ---\n");
            sb.append("  - transferLeader: ").append(faultInjector.transferLeaderCount.get()).append('\n');
            sb.append("  - gracefulStop: ").append(faultInjector.gracefulStopCount.get()).append('\n');
            sb.append("  - forceKill: ").append(faultInjector.forceKillCount.get()).append('\n');
            sb.append("  - addObserver: ").append(faultInjector.addObserverCount.get()).append('\n');
            sb.append("  - removeObserver: ").append(faultInjector.removeObserverCount.get()).append('\n');
            sb.append("  - changeMembersAdd: ").append(faultInjector.changeMembersAddCount.get()).append('\n');
            sb.append("  - changeMembersRemove: ").append(faultInjector.changeMembersRemoveCount.get()).append('\n');
            sb.append("  - successfulInjections: ")
                    .append(faultInjector.successfulInjectionCount.get()).append('\n');
            sb.append("  - injection failures: ").append(faultInjector.failCount.get()).append('\n');
        }
        if (benchmark) {
            sb.append("--- Benchmark Statistics ---\n");
            for (BenchmarkProcessInfo info : new BenchmarkProcessInfo[]{putProcess, getProcess}) {
                if (info != null) {
                    sb.append("  - ").append(info.config.operation)
                            .append(": success=").append(info.successCount)
                            .append(", fail=").append(info.failCount)
                            .append(", alive=").append(info.process.isAlive()).append('\n');
                }
            }
        }
        sb.append("=== Test Report End ===");
        log.info(sb.toString());
    }
}
