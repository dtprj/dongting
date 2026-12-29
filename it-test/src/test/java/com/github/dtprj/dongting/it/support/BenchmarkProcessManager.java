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

import com.github.dtprj.dongting.test.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Manage DtBenchmark process lifecycle for stress testing.
 *
 * @author huangli
 */
public class BenchmarkProcessManager {
    private static final Logger log = LoggerFactory.getLogger(BenchmarkProcessManager.class);

    private static final long GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS = Tick.tick(5);
    private final List<BenchmarkProcessInfo> processes = new ArrayList<>(2);
    private boolean stopping;

    public synchronized List<BenchmarkProcessInfo> getProcesses() {
        return List.copyOf(processes);
    }

    public synchronized void forceStopAll() {
        stopping = true;
        for (BenchmarkProcessInfo info : processes) {
            try {
                info.process.destroyForcibly();
            } catch (RuntimeException e) {
                log.warn("Failed to force stop DtBenchmark {}", info.config.operation, e);
            }
        }
    }

    public static class BenchmarkConfig {
        public final String operation;
        public final int maxPending;
        public final int threads;
        public final String servers;
        public final int groupId;
        public final File nodeDir;
        public final int durationSeconds;

        public BenchmarkConfig(String operation, int maxPending, int threads,
                               String servers, int groupId, File nodeDir, int durationSeconds) {
            this.operation = operation;
            this.maxPending = maxPending;
            this.threads = threads;
            this.servers = servers;
            this.groupId = groupId;
            this.nodeDir = nodeDir;
            this.durationSeconds = durationSeconds;
        }
    }

    public static class BenchmarkProcessInfo {
        public final Process process;
        public final BenchmarkConfig config;
        public final File stdoutFile;
        public final File stderrFile;
        long stdoutOffset;
        final StringBuilder pendingLine = new StringBuilder();
        public final AtomicLong successCount = new AtomicLong();
        public final AtomicLong failCount = new AtomicLong();
        public volatile long lastSuccessNanos;

        public BenchmarkProcessInfo(Process process, BenchmarkConfig config,
                                    File stdoutFile, File stderrFile) {
            this.process = process;
            this.config = config;
            this.stdoutFile = stdoutFile;
            this.stderrFile = stderrFile;
        }
    }

    /**
     * Start a DtBenchmark process
     */
    public void startBenchmark(BenchmarkConfig config) throws IOException, InterruptedException {
        log.info("Starting DtBenchmark {} process with max-pending={}, threads={}",
                config.operation, config.maxPending, config.threads);

        File distDir = ItUtil.findDistDir();
        File moduleDir = new File(distDir, "lib");
        File logbackFile = new File(new File(distDir, "conf"), "logback-benchmark.xml");
        File logsFile = new File(config.nodeDir, "logs");
        if (!logsFile.exists()) {
            assertTrue(logsFile.mkdirs());
        }

        // Create client.properties file with servers
        File clientPropsFile = new File(config.nodeDir, "client.properties");
        try (FileWriter writer = new FileWriter(clientPropsFile)) {
            writer.write("servers=" + config.servers + "\n");
        }

        // Build command
        List<String> command = new ArrayList<>();
        command.add(System.getProperty("java.home") + "/bin/java");
        command.add("-Xmx512M");
        command.add("-XX:MaxDirectMemorySize=256M");

        command.add("-Dlogback.configurationFile=" + logbackFile.getAbsolutePath());
        command.add("-DLOG_DIR=" + logsFile.getAbsolutePath());

        command.add("--module-path");
        command.add(moduleDir.getAbsolutePath());
        command.add("--add-exports");
        command.add("java.base/jdk.internal.misc=dongting.client");

        command.add("-m");
        command.add("dongting.dist/com.github.dtprj.dongting.dist.DtBenchmark");

        command.add("-s");
        command.add(clientPropsFile.getAbsolutePath());
        command.add("-g");
        command.add(String.valueOf(config.groupId));
        command.add("--op");
        command.add(config.operation);
        command.add("--max-pending");
        command.add(String.valueOf(config.maxPending));
        command.add("--duration");
        command.add(String.valueOf(config.durationSeconds));

        log.debug("Start command: {}", String.join(" ", command));

        // Redirect stdout/stderr to files to avoid memory overflow
        File stdoutFile = new File(logsFile, "stdout.log");
        File stderrFile = new File(logsFile, "stderr.log");

        // Start process
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.directory(config.nodeDir);
        pb.redirectOutput(ProcessBuilder.Redirect.to(stdoutFile));
        pb.redirectError(ProcessBuilder.Redirect.to(stderrFile));
        BenchmarkProcessInfo info;
        synchronized (this) {
            if (stopping) {
                throw new IllegalStateException("Benchmarks are shutting down");
            }
            info = new BenchmarkProcessInfo(pb.start(), config, stdoutFile, stderrFile);
            processes.add(info);
        }
        try {
            // Detect early exits during the first two seconds of warmup.
            if (info.process.waitFor(2, TimeUnit.SECONDS)) {
                throw new IOException("DtBenchmark " + config.operation + " exited during startup, exitCode="
                        + info.process.exitValue() + "\n" + collectLogs(info));
            }
            log.info("DtBenchmark {} is ready", config.operation);
        } catch (IOException | InterruptedException | RuntimeException | Error e) {
            try {
                forceStop(info);
                synchronized (this) {
                    processes.remove(info);
                }
            } catch (RuntimeException cleanupError) {
                e.addSuppressed(cleanupError);
            }
            throw e;
        }
    }

    private static void forceStop(BenchmarkProcessInfo info) {
        if (info.process.isAlive()) {
            info.process.destroyForcibly();
            if (!ItUtil.waitForExitUninterruptibly(info.process, Tick.tick(5))) {
                throw new IllegalStateException("DtBenchmark still alive after force stop: " + info.config.operation);
            }
        }
    }

    public void stopBenchmark(BenchmarkProcessInfo info) {
        Process process = info.process;
        if (!process.isAlive()) {
            throw new IllegalStateException("DtBenchmark " + info.config.operation
                    + " already exited, exitCode=" + process.exitValue());
        }
        log.info("Stopping DtBenchmark {}", info.config.operation);
        try {
            process.destroy();
            if (!ItUtil.waitForExitUninterruptibly(process, GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS)) {
                log.warn("DtBenchmark {} required force stop", info.config.operation);
            } else if (!ItUtil.expectedExit(process.exitValue(), false)) {
                throw new IllegalStateException("DtBenchmark " + info.config.operation
                        + " terminated with exit code " + process.exitValue());
            }
        } finally {
            forceStop(info);
        }
    }

    /**
     * Reads newly appended benchmark statistics. Success progress is only taken from the measured
     * (non-warmup) lines.
     */
    public void pollProgress(BenchmarkProcessInfo processInfo) throws IOException {
        if (processInfo == null || !processInfo.stdoutFile.isFile()) {
            return;
        }
        try (RandomAccessFile raf = new RandomAccessFile(processInfo.stdoutFile, "r")) {
            if (raf.length() < processInfo.stdoutOffset) {
                processInfo.stdoutOffset = 0;
                processInfo.pendingLine.setLength(0);
            }
            raf.seek(processInfo.stdoutOffset);
            byte[] buffer = new byte[8192];
            int n;
            while ((n = raf.read(buffer)) > 0) {
                processInfo.pendingLine.append(new String(buffer, 0, n, StandardCharsets.UTF_8));
                processInfo.stdoutOffset += n;
            }
        }
        String text = processInfo.pendingLine.toString();
        int start = 0;
        int newline;
        while ((newline = text.indexOf('\n', start)) >= 0) {
            String line = text.substring(start, newline).trim();
            parseProgressLine(processInfo, line);
            start = newline + 1;
        }
        processInfo.pendingLine.setLength(0);
        processInfo.pendingLine.append(text, start, text.length());
    }

    private static void parseProgressLine(BenchmarkProcessInfo info, String line) {
        if (!line.startsWith("[Now]")) {
            return;
        }
        long success = parseStat(line, "Success: ");
        long fail = parseStat(line, "Fail: ");
        info.successCount.addAndGet(success);
        info.failCount.addAndGet(fail);
        if (success > 0) {
            info.lastSuccessNanos = System.nanoTime();
        }
    }

    private static long parseStat(String line, String field) {
        int idx = line.indexOf(field);
        if (idx < 0) {
            return 0;
        }
        int start = idx + field.length();
        // Thousands separators use commas; fields are separated by ", ".
        int end = line.indexOf(", ", start);
        String value = (end >= 0 ? line.substring(start, end) : line.substring(start)).trim();
        try {
            return Long.parseLong(value.replace(",", ""));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Collect logs from a process (returns file paths since logs are redirected to files)
     */
    public StringBuilder collectLogs(BenchmarkProcessInfo processInfo) {
        StringBuilder sb = new StringBuilder();
        sb.append("=== DtBenchmark ").append(processInfo.config.operation).append(" Log Files ===\n");
        sb.append("STDOUT: ").append(processInfo.stdoutFile.getAbsolutePath()).append("\n");
        sb.append("STDERR: ").append(processInfo.stderrFile.getAbsolutePath()).append("\n");
        log.debug("Log file locations for DtBenchmark {}:\n{}", processInfo.config.operation, sb);
        return sb;
    }
}
