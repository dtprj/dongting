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

import com.github.dtprj.dongting.dist.Bootstrap;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

/**
 * Generate configuration files for integration tests.
 *
 * @author huangli
 */
public class ConfigFileGenerator {

    public static final String DTKV = "dtkv";
    public static final String DTMQ = "dtmq";

    public static class ProcessConfig {
        public final File configFile;
        public final File serversFile;
        public final File nodeDir;
        public final int nodeId;
        public final int replicatePort;
        public final int servicePort;

        ProcessConfig(int nodeId, File nodeDir, File configFile, File serversFile,
                      int replicatePort, int servicePort) {
            this.nodeDir = nodeDir;
            this.configFile = configFile;
            this.serversFile = serversFile;
            this.nodeId = nodeId;
            this.replicatePort = replicatePort;
            this.servicePort = servicePort;
        }
    }

    public static class GroupDefinition {
        public final int groupId;
        public final String stateMachine;
        public final int[] memberIds;
        public final int[] observerIds;
        private final Properties overrides = new Properties();

        public GroupDefinition(int groupId, String stateMachine, int[] memberIds, int[] observerIds) {
            if (groupId <= 0) {
                throw new IllegalArgumentException("groupId must be positive: " + groupId);
            }
            this.groupId = groupId;
            this.stateMachine = checkStateMachine(groupId, stateMachine);
            this.memberIds = checkIds(memberIds, "memberIds", false);
            this.observerIds = checkIds(observerIds, "observerIds", true);
            Set<Integer> memberSet = toSet(this.memberIds);
            for (int id : this.observerIds) {
                if (memberSet.contains(id)) {
                    throw new IllegalArgumentException("node " + id + " is both member and observer in group " + groupId);
                }
            }
        }

        public GroupDefinition override(String key, Object value) {
            Objects.requireNonNull(key);
            Objects.requireNonNull(value);
            overrides.setProperty(key, String.valueOf(value));
            return this;
        }
    }

    public static class ClusterConfigBuilder {
        private final int[] knownNodeIds;
        private final int[] startNodeIds;
        private final Path baseDir;
        private final List<GroupDefinition> groups;

        private Long electTimeout;
        private Long rpcTimeout;
        private Long connectTimeout;
        private Long heartbeatInterval;
        private Long pingInterval;

        public ClusterConfigBuilder(int[] knownNodeIds, int[] startNodeIds, Path baseDir,
                                    GroupDefinition... groups) {
            this.knownNodeIds = checkIds(knownNodeIds, "knownNodeIds", false);
            this.startNodeIds = checkIds(startNodeIds, "startNodeIds", false);
            this.baseDir = Objects.requireNonNull(baseDir);
            this.groups = List.of(Objects.requireNonNull(groups));
            Set<Integer> known = toSet(this.knownNodeIds);
            for (int id : this.startNodeIds) {
                if (!known.contains(id)) {
                    throw new IllegalArgumentException("start node " + id + " is not in knownNodeIds");
                }
            }
            Set<Integer> groupIds = new HashSet<>();
            for (GroupDefinition group : this.groups) {
                if (!groupIds.add(group.groupId)) {
                    throw new IllegalArgumentException("duplicate group id: " + group.groupId);
                }
                for (int id : group.memberIds) {
                    if (!known.contains(id)) {
                        throw new IllegalArgumentException("member " + id + " of group " + group.groupId + " is not in knownNodeIds");
                    }
                }
                for (int id : group.observerIds) {
                    if (!known.contains(id)) {
                        throw new IllegalArgumentException("observer " + id + " of group " + group.groupId + " is not in knownNodeIds");
                    }
                }
            }
        }

        public ClusterConfigBuilder electTimeout(Long electTimeout) {
            this.electTimeout = electTimeout;
            return this;
        }

        public ClusterConfigBuilder rpcTimeout(Long rpcTimeout) {
            this.rpcTimeout = rpcTimeout;
            return this;
        }

        public ClusterConfigBuilder connectTimeout(Long connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public ClusterConfigBuilder heartbeatInterval(Long heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        public ClusterConfigBuilder pingInterval(Long pingInterval) {
            this.pingInterval = pingInterval;
            return this;
        }

        public List<ProcessConfig> build() throws IOException {
            String serversStr = ItUtil.formatReplicateServers(knownNodeIds);
            List<ProcessConfig> result = new ArrayList<>(startNodeIds.length);
            for (int nodeId : startNodeIds) {
                result.add(createProcessConfig(nodeId, serversStr));
            }
            return result;
        }

        private ProcessConfig createProcessConfig(int nodeId, String serversStr) throws IOException {
            int replicatePort = ItUtil.replicatePort(nodeId);
            int servicePort = ItUtil.servicePort(nodeId);
            File nodeDir = baseDir.resolve("node" + nodeId).toFile();
            if (!nodeDir.exists() && !nodeDir.mkdirs()) {
                throw new IOException("Failed to create node directory: " + nodeDir);
            }

            File configFile = new File(nodeDir, "config.properties");
            Properties configProps = new Properties();
            configProps.setProperty("nodeId", String.valueOf(nodeId));
            configProps.setProperty("replicatePort", String.valueOf(replicatePort));
            configProps.setProperty("servicePort", String.valueOf(servicePort));
            configProps.setProperty("dataDir", new File(nodeDir, "data").getAbsolutePath());

            // calcIoThreads() may return 1 on small-heap JVMs (e.g. CI runners), force at least 2
            configProps.setProperty(Bootstrap.NIO_SERVER_PREFIX + ".ioThreads", "2");

            if (electTimeout != null) {
                configProps.setProperty("electTimeout", String.valueOf(electTimeout));
            }
            if (rpcTimeout != null) {
                configProps.setProperty("rpcTimeout", String.valueOf(rpcTimeout));
            }
            if (connectTimeout != null) {
                configProps.setProperty("connectTimeout", String.valueOf(connectTimeout));
            }
            if (heartbeatInterval != null) {
                configProps.setProperty("heartbeatInterval", String.valueOf(heartbeatInterval));
            }
            if (pingInterval != null) {
                configProps.setProperty("pingInterval", String.valueOf(pingInterval));
            }
            writeConfigFile(configProps, configFile);

            File serversFile = new File(nodeDir, "servers.properties");
            Properties serversProps = new Properties();
            serversProps.setProperty("servers", serversStr);
            for (GroupDefinition group : groups) {
                addGroupProperties(serversProps, group);
            }
            writeConfigFile(serversProps, serversFile);

            return new ProcessConfig(nodeId, nodeDir, configFile, serversFile, replicatePort, servicePort);
        }

        private void addGroupProperties(Properties serversProps, GroupDefinition group) {
            String prefix = Bootstrap.GROUP_PREFIX + "." + group.groupId;
            serversProps.setProperty(prefix + ".stateMachine", group.stateMachine);
            serversProps.setProperty(prefix + ".nodeIdOfMembers", ItUtil.formatMemberIds(group.memberIds));
            serversProps.setProperty(prefix + ".nodeIdOfObservers", ItUtil.formatMemberIds(group.observerIds));
            for (String key : group.overrides.stringPropertyNames()) {
                serversProps.setProperty(prefix + "." + key, group.overrides.getProperty(key));
            }
        }
    }

    private static String checkStateMachine(int groupId, String stateMachine) {
        if (stateMachine == null || stateMachine.isBlank()) {
            throw new IllegalArgumentException("stateMachine required for group " + groupId);
        }
        stateMachine = stateMachine.trim();
        if (!DTKV.equalsIgnoreCase(stateMachine) && !DTMQ.equalsIgnoreCase(stateMachine)) {
            throw new IllegalArgumentException("invalid stateMachine for group " + groupId + ": " + stateMachine);
        }
        return stateMachine.toLowerCase(Locale.ROOT);
    }

    private static int[] checkIds(int[] ids, String name, boolean allowEmpty) {
        if (ids == null) {
            throw new IllegalArgumentException(name + " is null");
        }
        if (!allowEmpty && ids.length == 0) {
            throw new IllegalArgumentException(name + " is empty");
        }
        Set<Integer> seen = new HashSet<>(ids.length);
        for (int id : ids) {
            if (id <= 0) {
                throw new IllegalArgumentException(name + " must be positive: " + id);
            }
            if (!seen.add(id)) {
                throw new IllegalArgumentException("duplicate id in " + name + ": " + id);
            }
        }
        return ids.clone();
    }

    private static Set<Integer> toSet(int[] ids) {
        Set<Integer> set = new HashSet<>(ids.length);
        for (int id : ids) {
            set.add(id);
        }
        return set;
    }

    /**
     * Write properties to file with comments
     */
    public static void writeConfigFile(Properties props, File file) throws IOException {
        try (FileWriter writer = new FileWriter(file)) {
            props.store(writer, "Generated by integration test");
        }
    }


}
