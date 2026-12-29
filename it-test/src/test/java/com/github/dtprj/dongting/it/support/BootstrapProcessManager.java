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

import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.test.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manage Bootstrap process lifecycle for integration tests.
 *
 * @author huangli
 */
public class BootstrapProcessManager {
    private static final Logger log = LoggerFactory.getLogger(BootstrapProcessManager.class);
    private static final AtomicInteger LOG_DIR_SEQ = new AtomicInteger();

    private final List<ProcessInfo> processes = new CopyOnWriteArrayList<>();
    private boolean stopping;

    public enum StopResult {
        GRACEFUL, FORCED, NOT_RUNNING
    }

    public static class ProcessInfo {
        public final Process process;
        public final ProcessConfig config;
        public final File logDir;
        public final File stdoutFile;
        public final File stderrFile;
        private volatile boolean stopRequested;

        public ProcessInfo(Process process, ProcessConfig config, File logDir,
                           File stdoutFile, File stderrFile) {
            this.process = process;
            this.config = config;
            this.logDir = logDir;
            this.stdoutFile = stdoutFile;
            this.stderrFile = stderrFile;
        }
    }

    /**
     * Start a Bootstrap node process
     */
    public boolean startNode(ProcessConfig config, long startTimeoutSeconds) throws IOException, InterruptedException {
        ProcessInfo processInfo;
        synchronized (this) {
            if (stopping) {
                throw new IllegalStateException("Cluster is shutting down");
            }
            processInfo = launchNode(config);
            processes.add(processInfo);
        }
        try {
            if (waitForPortReady(processInfo, startTimeoutSeconds)) {
                log.info("Node {} is ready on replicate port {}", config.nodeId, config.replicatePort);
                return true;
            }
        } catch (InterruptedException e) {
            cleanupFailedStart(processInfo);
            throw e;
        } catch (RuntimeException | Error e) {
            cleanupFailedStart(processInfo);
            throw e;
        }
        log.error("Node {} failed to start within {} seconds", config.nodeId, startTimeoutSeconds);
        cleanupFailedStart(processInfo);
        return false;
    }

    private ProcessInfo launchNode(ProcessConfig config) throws IOException {
        log.info("Starting node {} with replicate port {}, service port {}",
                config.nodeId, config.replicatePort, config.servicePort);

        File distDir = ItUtil.findDistDir();
        File moduleDir = new File(distDir, "lib");
        File logbackFile = new File(new File(distDir, "conf"), "logback-server.xml");
        File logBase = new File(config.nodeDir, "logs");
        if (!logBase.exists() && !logBase.mkdirs()) {
            throw new IOException("Failed to create log directory: " + logBase);
        }
        File logDir = createLogDir(logBase);

        log.debug("distDir: {}", distDir);
        log.debug("moduleDir: {}", moduleDir);
        log.debug("logbackFile: {}", logbackFile);
        log.debug("logDir: {}", logDir);

        // Build command
        List<String> command = new ArrayList<>();
        command.add(System.getProperty("java.home") + "/bin/java");
        command.add("-Xmx512M");
        command.add("-XX:MaxDirectMemorySize=256M");

        command.add("-Dlogback.configurationFile=" + logbackFile.getAbsolutePath());
        command.add("-DLOG_DIR=" + logDir.getAbsolutePath());

        command.add("--module-path");
        command.add(moduleDir.getAbsolutePath());
        command.add("--add-exports");
        command.add("java.base/jdk.internal.misc=dongting.client");

        command.add("-m");
        command.add("dongting.dist/com.github.dtprj.dongting.dist.Bootstrap");

        command.add("-c");
        command.add(config.configFile.getAbsolutePath());
        command.add("-s");
        command.add(config.serversFile.getAbsolutePath());

        log.debug("Start command: {}", String.join(" ", command));

        File stdoutFile = new File(logDir, "stdout.log");
        File stderrFile = new File(logDir, "stderr.log");

        // Start process
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.directory(config.nodeDir);
        pb.redirectOutput(ProcessBuilder.Redirect.to(stdoutFile));
        pb.redirectError(ProcessBuilder.Redirect.to(stderrFile));
        Process process = pb.start();

        return new ProcessInfo(process, config, logDir, stdoutFile, stderrFile);
    }

    private static File createLogDir(File logBase) throws IOException {
        while (true) {
            File dir = new File(logBase, "run-" + LOG_DIR_SEQ.incrementAndGet());
            if (dir.mkdirs()) {
                return dir;
            }
            if (!dir.exists()) {
                throw new IOException("Failed to create log directory: " + dir);
            }
        }
    }

    private void cleanupFailedStart(ProcessInfo processInfo) {
        forceStop0(processInfo);
    }

    /**
     * Wait for process to be ready
     */
    private boolean waitForPortReady(ProcessInfo processInfo, long timeoutSeconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);

        // First check if process is alive
        long checkInterval = 100;
        while (System.nanoTime() - deadline < 0) {
            if (!processInfo.process.isAlive()) {
                log.error("Node {} process died during startup", processInfo.config.nodeId);
                return false;
            }

            // Check if both replicate port AND service port are ready
            if (isPortListening(processInfo.config.replicatePort) && isPortListening(processInfo.config.servicePort)) {
                return true;
            }

            Thread.sleep(checkInterval);
        }

        return false;
    }

    /**
     * Check if a port is listening
     */
    private boolean isPortListening(int port) {
        try (Socket ignored = new Socket("127.0.0.1", port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public StopResult stopNode(ProcessInfo processInfo, long timeoutSeconds) throws InterruptedException {
        Process process = processInfo.process;
        beginStop(processInfo);

        log.info("Stopping node {}", processInfo.config.nodeId);

        process.destroy();
        try {
            if (process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                int exitCode = process.exitValue();
                log.info("Node {} terminated with exit code {}", processInfo.config.nodeId, exitCode);
                processes.remove(processInfo);
                if (!ItUtil.expectedExit(exitCode, false)) {
                    throw unexpectedExit(processInfo, "during shutdown");
                }
                return StopResult.GRACEFUL;
            }
        } catch (InterruptedException e) {
            forceStop0(processInfo);
            throw e;
        }
        log.warn("Node {} did not stop within {} seconds", processInfo.config.nodeId, timeoutSeconds);
        if (!forceStop0(processInfo)) {
            throw new IllegalStateException("Failed to stop node " + processInfo.config.nodeId);
        }
        return StopResult.FORCED;
    }

    public void checkForUnexpectedExits() {
        for (ProcessInfo info : processes) {
            if (!info.process.isAlive() && !info.stopRequested) {
                throw unexpectedExit(info, "before shutdown");
            }
        }
    }

    private void beginStop(ProcessInfo info) {
        info.stopRequested = true;
        if (!info.process.isAlive()) {
            processes.remove(info);
            throw unexpectedExit(info, "before shutdown");
        }
    }

    private static IllegalStateException unexpectedExit(ProcessInfo info, String when) {
        return new IllegalStateException("Node " + info.config.nodeId + " exited unexpectedly " + when
                + ", exitCode=" + info.process.exitValue() + ", logs=" + info.logDir);
    }

    public void forceStopNode(ProcessInfo info) {
        beginStop(info);
        if (!forceStop0(info)) {
            throw new IllegalStateException("Failed to force stop node " + info.config.nodeId);
        }
        if (!ItUtil.expectedExit(info.process.exitValue(), true)) {
            throw unexpectedExit(info, "during force stop");
        }
    }

    private boolean forceStop0(ProcessInfo processInfo) {
        Process process = processInfo.process;
        if (process.isAlive()) {
            log.info("Force stopping node {}", processInfo.config.nodeId);
            process.destroyForcibly();
        }
        if (!ItUtil.waitForExitUninterruptibly(process, Tick.tick(30))) {
            log.error("Failed to force stop node {}", processInfo.config.nodeId);
            return false;
        }
        processes.remove(processInfo);
        return true;
    }

    public synchronized void forceStopAll() {
        stopping = true;
        for (ProcessInfo info : processes) {
            try {
                info.process.destroyForcibly();
            } catch (RuntimeException e) {
                log.warn("Failed to force stop node {}", info.config.nodeId, e);
            }
        }
    }

    public void stopAllNodes(long timeoutSeconds) {
        synchronized (this) {
            stopping = true;
        }
        log.info("Stopping all {} nodes", processes.size());
        IllegalStateException failure = null;
        for (ProcessInfo info : processes) {
            try {
                if (stopNode(info, timeoutSeconds) != StopResult.GRACEFUL) {
                    throw new IllegalStateException("Node " + info.config.nodeId + " required force stop");
                }
            } catch (InterruptedException | RuntimeException e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = new IllegalStateException("Failed to stop cluster nodes gracefully", e);
                } else {
                    failure.addSuppressed(e);
                }
                if (info.process.isAlive()) {
                    try {
                        forceStop0(info);
                    } catch (RuntimeException cleanupError) {
                        failure.addSuppressed(cleanupError);
                    }
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Restart a node gracefully (stop then start)
     */
    public boolean restartNode(ProcessInfo processInfo, long timeoutSeconds) throws IOException, InterruptedException {
        if (processInfo == null) {
            throw new IllegalArgumentException("ProcessInfo cannot be null");
        }

        int nodeId = processInfo.config.nodeId;
        log.info("Restarting node {}", nodeId);

        // Stop the node gracefully
        StopResult stopResult = stopNode(processInfo, timeoutSeconds);
        if (stopResult == StopResult.FORCED) {
            log.error("Node {} did not stop gracefully before restart", nodeId);
            throw new IllegalStateException("Node " + nodeId + " did not stop gracefully before restart");
        }

        // Start the node again with the same config
        if (!startNode(processInfo.config, timeoutSeconds)) {
            log.error("Failed to restart node {}", nodeId);
            return false;
        }

        log.info("Node {} restarted successfully", nodeId);
        return true;
    }

    /**
     * Collect logs from a process (returns file paths since logs are redirected to files)
     */
    public StringBuilder collectLogs(ProcessInfo processInfo) {
        StringBuilder sb = new StringBuilder();
        sb.append("=== Node ").append(processInfo.config.nodeId).append(" Log Files ===\n");
        sb.append("LOG_DIR: ").append(processInfo.logDir.getAbsolutePath()).append("\n");
        sb.append("STDOUT: ").append(processInfo.stdoutFile.getAbsolutePath()).append("\n");
        sb.append("STDERR: ").append(processInfo.stderrFile.getAbsolutePath()).append("\n");
        log.debug("Log file locations for node {}:\n{}", processInfo.config.nodeId, sb);
        return sb;
    }

    public List<ProcessInfo> getProcesses() {
        return processes;
    }
}
