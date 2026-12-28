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

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.LifeCircle;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.ProcessInfo;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.StopResult;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.test.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Start and stop a cluster of Bootstrap processes.
 *
 * @author huangli
 */
public class ItCluster implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ItCluster.class);
    private static final long CLOSE_NODE_TIMEOUT_SECONDS = Tick.tick(10);
    private static final long CLOSE_CLIENT_TIMEOUT_SECONDS = Tick.tick(5);

    private final BootstrapProcessManager processManager = new BootstrapProcessManager();
    private final Map<Integer, ProcessConfig> configs = new LinkedHashMap<>();
    private final List<LifeCircle> clients = new ArrayList<>();

    public ItCluster(Path baseDir, int[] knownNodeIds, int[] startNodeIds,
                     GroupDefinition... groups) throws IOException {
        this(new ConfigFileGenerator.ClusterConfigBuilder(knownNodeIds, startNodeIds, baseDir, groups));
    }

    public ItCluster(ConfigFileGenerator.ClusterConfigBuilder builder) throws IOException {
        for (ProcessConfig config : builder.build()) {
            configs.put(config.nodeId, config);
        }
    }

    public List<ProcessConfig> getConfigs() {
        return new ArrayList<>(configs.values());
    }

    public ProcessConfig getConfig(int nodeId) {
        return requireConfig(nodeId);
    }

    public <T extends LifeCircle> T addClient(T client) {
        clients.add(client);
        return client;
    }

    public ProcessInfo findNode(int nodeId) {
        for (ProcessInfo processInfo : processManager.getProcesses()) {
            if (processInfo.config.nodeId == nodeId) {
                return processInfo;
            }
        }
        return null;
    }

    public void start(long timeoutSeconds) throws IOException, InterruptedException {
        for (int nodeId : configs.keySet()) {
            startNode(nodeId, timeoutSeconds);
        }
    }

    public ProcessInfo startNode(int nodeId, long timeoutSeconds) throws IOException, InterruptedException {
        ProcessConfig config = requireConfig(nodeId);
        if (findNode(nodeId) != null) {
            throw new IllegalStateException("Node already running: " + nodeId);
        }
        if (!processManager.startNode(config, timeoutSeconds)) {
            throw new IOException("Failed to start node " + nodeId);
        }
        return findNode(nodeId);
    }

    public StopResult stopNode(int nodeId, long timeoutSeconds) throws InterruptedException {
        requireConfig(nodeId);
        ProcessInfo processInfo = findNode(nodeId);
        if (processInfo == null) {
            return StopResult.NOT_RUNNING;
        }
        return processManager.stopNode(processInfo, timeoutSeconds);
    }

    public void forceStopNode(int nodeId) throws InterruptedException {
        requireConfig(nodeId);
        ProcessInfo processInfo = findNode(nodeId);
        if (processInfo == null) {
            return;
        }
        if (!processManager.forceStopNode(processInfo, true)) {
            throw new IllegalStateException("Failed to force stop node " + nodeId);
        }
    }

    public ProcessInfo restartNode(int nodeId, long timeoutSeconds) throws IOException, InterruptedException {
        requireConfig(nodeId);
        ProcessInfo processInfo = findNode(nodeId);
        if (processInfo != null) {
            StopResult result = processManager.stopNode(processInfo, timeoutSeconds);
            if (result == StopResult.FORCED) {
                throw new IllegalStateException("Node " + nodeId + " did not stop gracefully before restart");
            }
        }
        return startNode(nodeId, timeoutSeconds);
    }

    @Override
    public void close() {
        RuntimeException clientError = null;
        for (int i = clients.size() - 1; i >= 0; i--) {
            try {
                clients.get(i).stop(new DtTime(CLOSE_CLIENT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            } catch (RuntimeException e) {
                log.warn("Failed to stop client", e);
                if (clientError == null) {
                    clientError = e;
                }
            }
        }
        clients.clear();

        List<Integer> forcedNodes;
        try {
            forcedNodes = processManager.stopAllNodes(CLOSE_NODE_TIMEOUT_SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping cluster", e);
        }
        if (!forcedNodes.isEmpty()) {
            IllegalStateException e = new IllegalStateException("Nodes required force stop: " + forcedNodes);
            if (clientError != null) {
                e.addSuppressed(clientError);
            }
            throw e;
        }
        if (clientError != null) {
            throw clientError;
        }
    }

    private ProcessConfig requireConfig(int nodeId) {
        ProcessConfig config = configs.get(nodeId);
        if (config == null) {
            throw new IllegalArgumentException("Unknown node " + nodeId);
        }
        return config;
    }
}
