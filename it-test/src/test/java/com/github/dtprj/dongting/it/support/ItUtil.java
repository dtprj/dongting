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

import com.github.dtprj.dongting.log.BugLog;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.test.TestPorts;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * @author huangli
 */
public class ItUtil {
    private static final Logger log = LoggerFactory.getLogger(ItUtil.class);

    public static int replicatePort(int nodeId) {
        return TestPorts.getPort(2 * nodeId);
    }

    public static int servicePort(int nodeId) {
        return TestPorts.getPort(2 * nodeId + 1);
    }

    public static String formatReplicateServers(int[] nodeIds) {
        return formatServers(nodeIds, true);
    }

    public static String formatServiceServers(int[] nodeIds) {
        return formatServers(nodeIds, false);
    }

    private static String formatServers(int[] nodeIds, boolean replicate) {
        List<RaftNode> replicateNodes = new ArrayList<>();
        for (int nid : nodeIds) {
            int port = replicate ? ItUtil.replicatePort(nid) : ItUtil.servicePort(nid);
            RaftNode rn = new RaftNode(nid, new HostPort("127.0.0.1", port));
            replicateNodes.add(rn);
        }
        return RaftNode.formatServers(replicateNodes);
    }

    public static String formatMemberIds(int[] nodeIds) {
        if (nodeIds.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int id : nodeIds) {
            sb.append(id).append(",");
        }
        return sb.substring(0, sb.length() - 1);
    }

    public static ConfigFileGenerator.GroupDefinition withSmallStorage(
            ConfigFileGenerator.GroupDefinition group) {
        RaftGroupConfigEx defaults = new RaftGroupConfigEx(1, "", "");
        return group
                .override("idxItemsPerFile", defaults.idxItemsPerFile / 64)
                .override("idxCacheSize", defaults.idxCacheSize / 64)
                .override("idxFlushThreshold", defaults.idxFlushThreshold / 64)
                .override("logFileSize", defaults.logFileSize / 64);
    }

    /**
     * Stress runs use production storage and snapshot settings by default. Small storage is explicitly
     * selected by the caller when bounded local resources are required.
     */
    public static ConfigFileGenerator.GroupDefinition withStressStorage(
            ConfigFileGenerator.GroupDefinition group, boolean fullSize) {
        if (fullSize) {
            return group;
        }
        return withSmallStorage(group);
    }

    public static ConfigFileGenerator.GroupDefinition withSnapshotSeconds(
            ConfigFileGenerator.GroupDefinition group, int saveSnapshotSeconds) {
        return saveSnapshotSeconds > 0 ? group.override("saveSnapshotSeconds", saveSnapshotSeconds) : group;
    }

    public static File findDistDir() {
        File f = new File("").getAbsoluteFile();
        File projectRoot;
        if (f.getName().equals("it-test")) {
            projectRoot = f.getParentFile();
        } else {
            projectRoot = f;
        }
        File result = new File(projectRoot.getAbsolutePath() + File.separator
                + "target" + File.separator + "dongting-dist");
        if (!result.exists() || !result.isDirectory()) {
            throw new RuntimeException("can't find dongting-dist dir");
        }
        return result;
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    static boolean expectedExit(int code, boolean force) {
        // ProcessImpl uses TerminateProcess(..., 1) on Windows, SIGTERM/SIGKILL on Unix.
        if (File.separatorChar == '\\') {
            return code == 1;
        }
        return force ? code == 137 : code == 0 || code == 143;
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    static boolean waitForExitUninterruptibly(Process process, long timeoutSeconds) {
        boolean interrupted = Thread.interrupted();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
            while (process.isAlive()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                try {
                    process.waitFor(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            return true;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @SuppressWarnings("NullableProblems")
    public static void deleteDir(File dir) {
        if (dir == null || !dir.exists()) {
            return;
        }
        if (BugLog.getCount() != 0) {
            throw new AssertionError("Client BugLog recorded, keeping " + dir + ": " + BugLog.getFirstError());
        }
        try {
            Files.walkFileTree(dir.toPath(), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                    if (exc != null) {
                        throw exc;
                    }
                    Files.deleteIfExists(d);
                    return FileVisitResult.CONTINUE;
                }
            });
            log.info("Deleted test dir: {}", dir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete test dir: " + dir, e);
        }
    }
}
