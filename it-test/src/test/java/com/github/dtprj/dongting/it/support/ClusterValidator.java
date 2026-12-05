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
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.admin.AdminRaftClient;
import org.junit.jupiter.api.Assertions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Tools for validating the correctness of the cluster.
 *
 * @author huangli
 */
@SuppressWarnings("BusyWait")
public class ClusterValidator {
    private static final Logger log = LoggerFactory.getLogger(ClusterValidator.class);

    private static final long QUERY_RETRY_INTERVAL_MS = 100;
    private static final long SINGLE_QUERY_TIMEOUT_SECONDS = 2;

    private final AdminRaftClient adminClient;

    public ClusterValidator() {
        adminClient = new AdminRaftClient();
    }

    /**
     * Initialize AdminRaftClient and configure cluster
     */
    public void initialize(int[] nodeIds, int groupId) {
        String servers = ItUtil.formatReplicateServers(nodeIds);

        adminClient.start();

        // Add node information
        adminClient.clientAddNode(servers);

        // Add group information
        adminClient.getGroupInfoManager().addOrUpdateGroup(groupId, nodeIds);

        log.info("AdminRaftClient initialized successfully");
    }

    public AdminRaftClient getAdminClient() {
        return adminClient;
    }

    /**
     * Query status from specified nodes
     */
    public Map<Integer, QueryStatusResp> queryNodeStatus(int groupId, int[] nodeIds) {
        Map<Integer, QueryStatusResp> result = new HashMap<>();

        for (int nodeId : nodeIds) {
            try {
                QueryStatusResp status = adminClient.queryRaftServerStatus(nodeId, groupId)
                        .get(SINGLE_QUERY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                result.put(nodeId, status);
                log.debug("Queried status from node {}: term={}, leaderId={}",
                        nodeId, status.term, status.leaderId);
            } catch (Exception e) {
                log.debug("Failed to query node {}: {}", nodeId, e.getMessage());
            }
        }

        return result;
    }

    /**
     * Wait for all nodes in the cluster to reach full consistency
     * (same leader, term, members, observers, and groupReady flag)
     */
    public int waitForClusterConsistency(int groupId, int[] nodeIds, long timeoutSeconds) throws Exception {
        log.info("Waiting for cluster consistency (timeout: {} seconds)", timeoutSeconds);

        DtTime deadline = new DtTime(timeoutSeconds, TimeUnit.SECONDS);
        int attemptCount = 0;
        Map<Integer, QueryStatusResp> allStatus = null;

        while (!deadline.isTimeout()) {
            attemptCount++;

            try {
                allStatus = queryNodeStatus(groupId, nodeIds);
                if (allStatus.size() == nodeIds.length && validateFullConsistency(allStatus)) {
                    QueryStatusResp sample = allStatus.values().iterator().next();
                    log.info("Cluster consistency achieved: leaderId={}, term={}, members={}, observers={}",
                            sample.leaderId, sample.term, sample.members, sample.observers);
                    return sample.leaderId;
                }

                if (attemptCount % 100 == 0) {
                    log.info("Cluster consistency validation failed, attempt {}", attemptCount);
                    printClusterStatus(allStatus);
                }
            } catch (Exception e) {
                log.debug("Failed to query status (attempt {}): {}", attemptCount, e.getMessage());
            }

            Thread.sleep(QUERY_RETRY_INTERVAL_MS);
        }

        log.error("Cluster consistency timeout after {} attempts.", attemptCount);
        printClusterStatus(allStatus);

        throw new RuntimeException("Cluster consistency timeout after " + timeoutSeconds + " seconds");
    }

    /**
     * Wait for cluster consistency by first discovering current members and observers from a ready node.
     * This method is useful when cluster configuration may have changed (e.g., after members change).
     */
    public int waitForClusterConsistencyAutoDiscover(int groupId, long timeoutSeconds) throws Exception {
        log.info("Waiting for cluster consistency with auto-discover (timeout: {} seconds)", timeoutSeconds);

        DtTime deadline = new DtTime(timeoutSeconds, TimeUnit.SECONDS);
        int attemptCount = 0;

        Set<Integer> currentNodes = null;
        while (!deadline.isTimeout() && currentNodes == null) {
            attemptCount++;

            currentNodes = discoverCurrentNodes(groupId);

            if (currentNodes == null) {
                if (attemptCount % 100 == 0) {
                    log.info("Waiting to discover cluster configuration, attempt {}", attemptCount);
                }
                Thread.sleep(QUERY_RETRY_INTERVAL_MS);
            }
        }

        if (currentNodes == null) {
            throw new RuntimeException("Cluster consistency timeout after " + timeoutSeconds + " seconds");
        }

        long remainingSeconds = Math.max(1, deadline.rest(TimeUnit.SECONDS));
        int[] nodeIdsToQuery = currentNodes.stream().mapToInt(Integer::intValue).toArray();
        return waitForClusterConsistency(groupId, nodeIdsToQuery, remainingSeconds);
    }

    /**
     * Discover current cluster members and observers from leader.
     *
     * @return Set of current nodes (members + observers), or null if no leader found
     */
    private Set<Integer> discoverCurrentNodes(int groupId) {
        try {
            RaftNode leaderNode = adminClient.getGroupInfoManager().fetchLeader(groupId).get(5, TimeUnit.SECONDS).leader;
            if (leaderNode == null) {
                log.debug("No leader found for group {}", groupId);
                return null;
            }
            QueryStatusResp status = adminClient.queryRaftServerStatus(leaderNode.nodeId, groupId)
                    .get(5, TimeUnit.SECONDS);
            if (status.isGroupReady() && !status.isStopped()) {
                Set<Integer> currentNodes = new HashSet<>();
                currentNodes.addAll(status.members);
                currentNodes.addAll(status.observers);
                log.info("Discovered cluster nodes from leader {}: members={}, observers={}",
                        status.nodeId, status.members, status.observers);
                return currentNodes;
            }
        } catch (Exception e) {
            log.debug("Failed to discover cluster nodes: {}", e.getMessage());
        }
        return null;
    }

    private static void printClusterStatus(Map<Integer, QueryStatusResp> allStatus) {
        if (allStatus == null || allStatus.isEmpty()) {
            log.info("  No status available");
            return;
        }
        for (Map.Entry<Integer, QueryStatusResp> entry : allStatus.entrySet()) {
            QueryStatusResp status = entry.getValue();
            log.info("  Node {}: leaderId={}, term={}, groupReady={}, members={}, observers={}",
                    entry.getKey(), status.leaderId, status.term, status.isGroupReady(),
                    status.members, status.observers);
        }
    }

    /**
     * Validate full cluster consistency including leader, term, members, observers, and groupReady
     */
    private boolean validateFullConsistency(Map<Integer, QueryStatusResp> allStatus) {
        if (allStatus.isEmpty()) {
            return false;
        }

        Set<Integer> leaderIds = new HashSet<>();
        Set<Integer> terms = new HashSet<>();
        Set<Set<Integer>> membersSets = new HashSet<>();
        Set<Set<Integer>> observersSets = new HashSet<>();
        boolean allGroupReady = true;

        for (Map.Entry<Integer, QueryStatusResp> entry : allStatus.entrySet()) {
            QueryStatusResp status = entry.getValue();

            if (status.isStopped()) {
                log.warn("Node {} group is stopped, shouldStop={}, fatalError={}",
                        entry.getKey(), status.isShouldStop(), status.isFatalError());
                return false;
            }

            leaderIds.add(status.leaderId);
            terms.add(status.term);
            membersSets.add(new HashSet<>(status.members));
            observersSets.add(new HashSet<>(status.observers));

            if (!status.isGroupReady()) {
                allGroupReady = false;
                log.debug("Node {} is not groupReady yet", entry.getKey());
            }

            if (status.isBug()) {
                log.error("Node {} has bug flag set. First error:\n{}", entry.getKey(), status.firstError);
            }
            Assertions.assertFalse(status.isBug(), "Node " + entry.getKey() + " has bug flag set");
        }

        boolean leaderConsistent = leaderIds.size() == 1;
        boolean termConsistent = terms.size() == 1;
        boolean membersConsistent = membersSets.size() == 1;
        boolean observersConsistent = observersSets.size() == 1;

        if (leaderConsistent && termConsistent && membersConsistent && observersConsistent && allGroupReady) {
            int leaderId = leaderIds.iterator().next();
            return leaderId > 0 && allStatus.get(leaderId) != null;
        }

        return false;
    }

    /**
     * Close the AdminRaftClient
     */
    public void close() {
        try {
            if (adminClient.getStatus() == AdminRaftClient.STATUS_RUNNING) {
                adminClient.stop(new DtTime(5, TimeUnit.SECONDS));
            }
            log.info("AdminRaftClient stopped");
        } catch (Exception e) {
            log.warn("Error stopping AdminRaftClient", e);
        }
    }
}
