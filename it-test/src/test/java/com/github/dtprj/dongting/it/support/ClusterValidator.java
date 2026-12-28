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
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.ProcessInfo;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.admin.AdminRaftClient;
import com.github.dtprj.dongting.raft.server.RaftServerConfig;
import com.github.dtprj.dongting.test.Tick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * Tools for validating the correctness of the cluster.
 *
 * @author huangli
 */
@SuppressWarnings("BusyWait")
public class ClusterValidator implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ClusterValidator.class);

    private static final long QUERY_RETRY_INTERVAL_MS = 100;
    private static final long SINGLE_QUERY_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(Tick.tick(2));
    // A split vote needs a second election timeout, plus jitter and time for replicas to agree.
    private static final long FAILOVER_TIMEOUT_SECONDS = Tick.tick(
            TimeUnit.MILLISECONDS.toSeconds(2 * new RaftServerConfig().electTimeout) + 5);
    private static final int LOG_TAIL_BYTES = 2048;

    private final AdminRaftClient adminClient;
    private final ItCluster cluster;

    public ClusterValidator() {
        this(null);
    }

    public ClusterValidator(ItCluster cluster) {
        this.cluster = cluster;
        this.adminClient = new AdminRaftClient();
    }

    /**
     * Initialize AdminRaftClient and configure cluster
     */
    public void initialize(int[] nodeIds, int groupId) {
        String servers = ItUtil.formatReplicateServers(nodeIds);

        adminClient.start();
        adminClient.clientAddNode(servers);
        addGroupInfo(groupId, nodeIds);

        log.info("AdminRaftClient initialized successfully");
    }

    public void addGroupInfo(int groupId, int[] nodeIds) {
        adminClient.getGroupInfoManager().addOrUpdateGroup(groupId, nodeIds);
    }

    public AdminRaftClient getAdminClient() {
        return adminClient;
    }

    public Map<Integer, QueryStatusResp> queryNodeStatus(int groupId, int[] nodeIds) {
        return queryNodeStatus0(groupId, nodeIds, 0).statuses;
    }

    public Map<Integer, QueryStatusResp> waitForHealthy(int groupId, int[] nodeIds,
                                                        long timeoutSeconds) throws Exception {
        return waitForCondition("health", groupId, nodeIds, timeoutSeconds, deadlineNanos(timeoutSeconds),
                this::healthProblem);
    }

    public int waitForLeader(int groupId, int[] nodeIds, long timeoutSeconds) throws Exception {
        Map<Integer, QueryStatusResp> statuses = waitForCondition("leader election", groupId, nodeIds,
                timeoutSeconds, deadlineNanos(timeoutSeconds), this::leaderProblem);
        return leaderId(statuses);
    }

    public int waitForLeader(int groupId, int[] nodeIds, int expectedLeaderId,
                             long timeoutSeconds) throws Exception {
        Map<Integer, QueryStatusResp> statuses = waitForCondition("leader " + expectedLeaderId, groupId, nodeIds,
                timeoutSeconds, deadlineNanos(timeoutSeconds), poll -> {
                    String problem = leaderProblem(poll);
                    if (problem != null) {
                        return problem;
                    }
                    QueryStatusResp sample = poll.statuses.values().iterator().next();
                    return sample.leaderId == expectedLeaderId ? null
                            : "leaderId=" + sample.leaderId + ", expected " + expectedLeaderId;
                });
        return leaderId(statuses);
    }

    public int waitForNewLeader(int groupId, int[] nodeIds, int oldLeaderId, int oldTerm) throws Exception {
        Map<Integer, QueryStatusResp> statuses = waitForCondition("new leader", groupId, nodeIds,
                FAILOVER_TIMEOUT_SECONDS, deadlineNanos(FAILOVER_TIMEOUT_SECONDS), poll -> {
                    String problem = leaderProblem(poll);
                    if (problem != null) {
                        return problem;
                    }
                    QueryStatusResp sample = poll.statuses.values().iterator().next();
                    if (sample.leaderId == oldLeaderId) {
                        return "leader is still " + oldLeaderId;
                    }
                    if (sample.term <= oldTerm) {
                        return "term " + sample.term + " did not increase from " + oldTerm;
                    }
                    return null;
                });
        return leaderId(statuses);
    }

    public Map<Integer, QueryStatusResp> waitForConfig(int groupId, int[] nodeIds,
                                                       Set<Integer> members, Set<Integer> observers,
                                                       long timeoutSeconds) throws Exception {
        return waitForCondition("group config", groupId, nodeIds, timeoutSeconds, deadlineNanos(timeoutSeconds),
                poll -> configProblem(poll, members, observers, Set.of(), Set.of(), null));
    }

    public Map<Integer, QueryStatusResp> waitForConfig(int groupId, int[] nodeIds,
                                                       Set<Integer> members, Set<Integer> observers,
                                                       Set<Integer> preparedMembers, Set<Integer> preparedObservers,
                                                       long expectedLastConfigChangeIndex,
                                                       long timeoutSeconds) throws Exception {
        return waitForCondition("group config", groupId, nodeIds, timeoutSeconds, deadlineNanos(timeoutSeconds),
                poll -> configProblem(poll, members, observers, preparedMembers, preparedObservers,
                        expectedLastConfigChangeIndex));
    }

    public Map<Integer, QueryStatusResp> waitForApplied(int groupId, int[] nodeIds,
                                                        long targetIndex, long timeoutSeconds) throws Exception {
        return waitForCondition("apply progress", groupId, nodeIds, timeoutSeconds, deadlineNanos(timeoutSeconds),
                poll -> appliedProblem(poll, targetIndex));
    }

    public int waitForClusterConsistency(int groupId, int[] nodeIds, long timeoutSeconds) throws Exception {
        log.info("Waiting for cluster consistency (timeout: {} seconds)", timeoutSeconds);
        Map<Integer, QueryStatusResp> statuses = waitForCondition("cluster consistency", groupId, nodeIds,
                timeoutSeconds, deadlineNanos(timeoutSeconds), this::clusterConsistencyProblem);
        QueryStatusResp sample = statuses.values().iterator().next();
        log.info("Cluster consistency achieved: leaderId={}, term={}, members={}, observers={}",
                sample.leaderId, sample.term, sample.members, sample.observers);
        return sample.leaderId;
    }

    public int waitForClusterConsistencyAutoDiscover(int groupId, long timeoutSeconds) throws Exception {
        log.info("Waiting for cluster consistency with auto-discover (timeout: {} seconds)", timeoutSeconds);
        long deadlineNanos = deadlineNanos(timeoutSeconds);
        Set<Integer> currentNodes = null;
        int attemptCount = 0;
        while (System.nanoTime() - deadlineNanos < 0 && currentNodes == null) {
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
            String message = "auto-discover timed out after " + timeoutSeconds + " seconds";
            log.error(message);
            throw new AssertionError(message);
        }
        int[] nodeIds = currentNodes.stream().mapToInt(Integer::intValue).toArray();
        Map<Integer, QueryStatusResp> statuses = waitForCondition("cluster consistency", groupId, nodeIds,
                timeoutSeconds, deadlineNanos, this::clusterConsistencyProblem);
        return leaderId(statuses);
    }

    public void assertHealthy(int groupId, int[] nodeIds) {
        assertCondition("health", groupId, nodeIds, this::healthProblem);
    }

    public int assertLeader(int groupId, int[] nodeIds) {
        return leaderId(assertCondition("leader election", groupId, nodeIds, this::leaderProblem));
    }

    public void assertConfig(int groupId, int[] nodeIds, Set<Integer> members, Set<Integer> observers,
                             Set<Integer> preparedMembers, Set<Integer> preparedObservers,
                             long expectedLastConfigChangeIndex) {
        assertCondition("group config", groupId, nodeIds,
                poll -> configProblem(poll, members, observers, preparedMembers, preparedObservers,
                        expectedLastConfigChangeIndex));
    }

    public void assertApplied(int groupId, int[] nodeIds, long targetIndex) {
        assertCondition("apply progress", groupId, nodeIds, poll -> appliedProblem(poll, targetIndex));
    }

    private Map<Integer, QueryStatusResp> waitForCondition(String description, int groupId, int[] nodeIds,
                                                           long timeoutSeconds, long deadlineNanos,
                                                           Function<PollResult, String> condition) throws Exception {
        Map<Integer, Exception> firstErrors = new LinkedHashMap<>();
        Map<Integer, Exception> lastErrors = new LinkedHashMap<>();
        PollResult lastPoll = new PollResult(groupId, nodeIds);
        Map<Integer, QueryStatusResp> latestStatuses = new LinkedHashMap<>();
        String lastProblem = null;
        int attemptCount = 0;
        while (System.nanoTime() - deadlineNanos < 0) {
            attemptCount++;
            PollResult poll = queryNodeStatus0(groupId, nodeIds, deadlineNanos);
            lastPoll = poll;
            latestStatuses.putAll(poll.statuses);
            for (int nodeId : nodeIds) {
                Exception e = poll.errors.get(nodeId);
                if (e != null) {
                    firstErrors.putIfAbsent(nodeId, e);
                    lastErrors.put(nodeId, e);
                }
            }
            String terminal = terminalProblem(poll);
            if (terminal != null) {
                throw failure(description + " failed for group " + groupId + ": " + terminal,
                        diagnosticPoll(groupId, nodeIds, latestStatuses, poll), firstErrors, lastErrors, false);
            }
            String problem = condition.apply(poll);
            if (problem == null) {
                return poll.statuses;
            }
            lastProblem = problem;
            if (attemptCount % 100 == 0) {
                log.info("Waiting for {} (group {}): {}", description, groupId, problem);
            }
            Thread.sleep(QUERY_RETRY_INTERVAL_MS);
        }
        String message = description + " timed out after " + timeoutSeconds + " seconds for group " + groupId;
        if (lastProblem != null) {
            message += ": " + lastProblem;
        }
        throw failure(message, diagnosticPoll(groupId, nodeIds, latestStatuses, lastPoll),
                firstErrors, lastErrors, true);
    }

    private Map<Integer, QueryStatusResp> assertCondition(String description, int groupId, int[] nodeIds,
                                                          Function<PollResult, String> condition) {
        PollResult poll = queryNodeStatus0(groupId, nodeIds, 0);
        String terminal = terminalProblem(poll);
        if (terminal == null) {
            terminal = condition.apply(poll);
        }
        if (terminal != null) {
            throw failure(description + " failed for group " + groupId + ": " + terminal,
                    poll, poll.errors, poll.errors, false);
        }
        return poll.statuses;
    }

    private String terminalProblem(PollResult poll) {
        if (cluster != null) {
            for (int nodeId : poll.nodeIds) {
                ProcessInfo processInfo = cluster.findNode(nodeId);
                if (processInfo == null) {
                    return "node " + nodeId + " process is not running";
                }
                if (!processInfo.process.isAlive()) {
                    return "node " + nodeId + " process exited with code " + processInfo.process.exitValue();
                }
            }
        }
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (status == null) {
                continue;
            }
            if (status.nodeId != nodeId || status.groupId != poll.groupId) {
                return "node " + nodeId + " status identity mismatch: nodeId=" + status.nodeId
                        + ", groupId=" + status.groupId;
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
            if (status.isShouldStop()) {
                return "node " + nodeId + " is stopping unexpectedly";
            }
            if (status.isFinished()) {
                return "node " + nodeId + " group fiber is finished unexpectedly";
            }
        }
        return null;
    }

    private String healthProblem(PollResult poll) {
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (status == null) {
                return "node " + nodeId + " has no status";
            }
            if (!status.isInitFinished()) {
                return "node " + nodeId + " init is not finished";
            }
            if (!status.isGroupReady()) {
                return "node " + nodeId + " group is not ready";
            }
        }
        return null;
    }

    private String leaderProblem(PollResult poll) {
        String problem = healthProblem(poll);
        if (problem != null) {
            return problem;
        }
        return leaderConsistencyProblem(poll);
    }

    private String leaderConsistencyProblem(PollResult poll) {
        QueryStatusResp first = null;
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (first == null) {
                first = status;
            } else if (status.leaderId != first.leaderId || status.term != first.term) {
                return "node " + nodeId + " has leaderId=" + status.leaderId + ", term=" + status.term
                        + ", expected leaderId=" + first.leaderId + ", term=" + first.term;
            }
        }
        if (first == null) {
            return "no status";
        }
        int expectedLeaderId = first.leaderId;
        int expectedTerm = first.term;
        if (expectedLeaderId <= 0) {
            return "no leader elected, term=" + expectedTerm;
        }
        if (!poll.statuses.containsKey(expectedLeaderId)) {
            return "leader node " + expectedLeaderId + " is not in the queried nodes";
        }
        int leaderCount = 0;
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            boolean isLeaderRole = status.role == RaftRole.leader.code;
            if (isLeaderRole) {
                leaderCount++;
            }
            if (nodeId == expectedLeaderId) {
                if (!isLeaderRole) {
                    return "leader node " + nodeId + " has role " + roleName(status.role);
                }
                if (status.observers.contains(nodeId)) {
                    return "leader node " + nodeId + " is an observer";
                }
            } else if (isLeaderRole) {
                return "node " + nodeId + " has leader role but leaderId=" + expectedLeaderId;
            } else if (status.observers.contains(nodeId)) {
                if (status.role != RaftRole.observer.code) {
                    return "observer node " + nodeId + " has role " + roleName(status.role);
                }
            } else if (status.members.contains(nodeId)) {
                if (status.role != RaftRole.follower.code) {
                    return "member node " + nodeId + " has role " + roleName(status.role);
                }
            } else {
                return "node " + nodeId + " is not a member or observer";
            }
        }
        if (leaderCount != 1) {
            return "expected exactly one leader node, found " + leaderCount;
        }
        return null;
    }

    private String clusterConsistencyProblem(PollResult poll) {
        String problem = healthProblem(poll);
        if (problem != null) {
            return problem;
        }
        problem = leaderConsistencyProblem(poll);
        if (problem != null) {
            return problem;
        }
        Set<Integer> members = null;
        Set<Integer> observers = null;
        Set<Integer> preparedMembers = null;
        Set<Integer> preparedObservers = null;
        long lastConfigChangeIndex = -1;
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (members == null) {
                members = status.members;
                observers = status.observers;
                preparedMembers = status.preparedMembers;
                preparedObservers = status.preparedObservers;
                lastConfigChangeIndex = status.lastConfigChangeIndex;
            } else if (!members.equals(status.members) || !observers.equals(status.observers)
                    || !preparedMembers.equals(status.preparedMembers)
                    || !preparedObservers.equals(status.preparedObservers)
                    || lastConfigChangeIndex != status.lastConfigChangeIndex) {
                return "node " + nodeId + " config differs: members=" + status.members
                        + ", observers=" + status.observers
                        + ", preparedMembers=" + status.preparedMembers
                        + ", preparedObservers=" + status.preparedObservers
                        + ", lastConfigChangeIndex=" + status.lastConfigChangeIndex;
            }
        }
        return null;
    }

    private String configProblem(PollResult poll, Set<Integer> members, Set<Integer> observers,
                                 Set<Integer> preparedMembers, Set<Integer> preparedObservers,
                                 Long expectedLastConfigChangeIndex) {
        String problem = healthProblem(poll);
        if (problem != null) {
            return problem;
        }
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (!members.equals(status.members)) {
                return "node " + nodeId + " members=" + status.members + ", expected " + members;
            }
            if (!observers.equals(status.observers)) {
                return "node " + nodeId + " observers=" + status.observers + ", expected " + observers;
            }
            if (!preparedMembers.equals(status.preparedMembers)) {
                return "node " + nodeId + " preparedMembers=" + status.preparedMembers
                        + ", expected " + preparedMembers;
            }
            if (!preparedObservers.equals(status.preparedObservers)) {
                return "node " + nodeId + " preparedObservers=" + status.preparedObservers
                        + ", expected " + preparedObservers;
            }
            if (expectedLastConfigChangeIndex != null
                    && status.lastConfigChangeIndex != expectedLastConfigChangeIndex) {
                return "node " + nodeId + " lastConfigChangeIndex=" + status.lastConfigChangeIndex
                        + ", expected " + expectedLastConfigChangeIndex;
            }
        }
        return null;
    }

    private String appliedProblem(PollResult poll, long targetIndex) {
        String problem = healthProblem(poll);
        if (problem != null) {
            return problem;
        }
        for (int nodeId : poll.nodeIds) {
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (status.lastApplied < targetIndex) {
                return "node " + nodeId + " lastApplied=" + status.lastApplied
                        + ", expected at least " + targetIndex;
            }
        }
        return null;
    }

    private PollResult queryNodeStatus0(int groupId, int[] nodeIds, long deadlineNanos) {
        PollResult result = new PollResult(groupId, nodeIds);
        for (int nodeId : nodeIds) {
            long timeoutNanos = SINGLE_QUERY_TIMEOUT_NANOS;
            if (deadlineNanos != 0) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    result.errors.put(nodeId, new TimeoutException("validation deadline exceeded"));
                    continue;
                }
                timeoutNanos = Math.min(timeoutNanos, remainingNanos);
            }
            try {
                QueryStatusResp status = adminClient.queryRaftServerStatus(nodeId, groupId)
                        .get(timeoutNanos, TimeUnit.NANOSECONDS);
                result.statuses.put(nodeId, status);
                log.debug("Queried status from node {}: term={}, leaderId={}",
                        nodeId, status.term, status.leaderId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while querying node " + nodeId
                        + ", group " + groupId, e);
            } catch (Exception e) {
                result.errors.put(nodeId, e);
                log.debug("Failed to query node {} group {}: {}", nodeId, groupId, e.getMessage());
            }
        }
        return result;
    }

    private AssertionError failure(String message, PollResult poll,
                                   Map<Integer, Exception> firstErrors,
                                   Map<Integer, Exception> lastErrors, boolean attachFirstError) {
        StringBuilder sb = new StringBuilder(message).append('\n');
        appendDiagnostics(sb, poll, firstErrors, lastErrors);
        String text = sb.toString();
        log.error(text);
        Throwable firstError = firstError(firstErrors);
        if (attachFirstError && firstError != null) {
            return new AssertionError(text, firstError);
        }
        return new AssertionError(text);
    }

    private static Throwable firstError(Map<Integer, Exception> errors) {
        for (Exception e : errors.values()) {
            if (e != null) {
                return e;
            }
        }
        return null;
    }

    private static PollResult diagnosticPoll(int groupId, int[] nodeIds,
                                            Map<Integer, QueryStatusResp> statuses, PollResult poll) {
        PollResult result = new PollResult(groupId, nodeIds);
        result.statuses.putAll(statuses);
        result.errors.putAll(poll.errors);
        return result;
    }

    private void appendDiagnostics(StringBuilder sb, PollResult poll,
                                   Map<Integer, Exception> firstErrors,
                                   Map<Integer, Exception> lastErrors) {
        for (int nodeId : poll.nodeIds) {
            sb.append("node ").append(nodeId).append(": ");
            QueryStatusResp status = poll.statuses.get(nodeId);
            if (status == null) {
                sb.append("no status");
            } else {
                appendStatus(sb, status);
            }
            Exception first = firstErrors.get(nodeId);
            if (first != null) {
                sb.append("; firstQueryError=").append(first);
            }
            Exception last = lastErrors.get(nodeId);
            if (last != null && last != first) {
                sb.append("; lastQueryError=").append(last);
            }
            if (cluster != null) {
                ProcessInfo processInfo = cluster.findNode(nodeId);
                if (processInfo == null) {
                    sb.append("; process=not running");
                } else {
                    sb.append("; processAlive=").append(processInfo.process.isAlive());
                    sb.append("; logDir=").append(processInfo.logDir.getAbsolutePath());
                }
            }
            sb.append('\n');
            appendLogs(sb, nodeId);
        }
    }

    private static void appendStatus(StringBuilder sb, QueryStatusResp status) {
        sb.append("nodeId=").append(status.nodeId)
                .append(", groupId=").append(status.groupId)
                .append(", role=").append(roleName(status.role))
                .append(", leaderId=").append(status.leaderId)
                .append(", term=").append(status.term)
                .append(", initFinished=").append(status.isInitFinished())
                .append(", initFailed=").append(status.isInitFailed())
                .append(", groupReady=").append(status.isGroupReady())
                .append(", shouldStop=").append(status.isShouldStop())
                .append(", finished=").append(status.isFinished())
                .append(", fatalError=").append(status.isFatalError())
                .append(", bug=").append(status.isBug())
                .append(", firstError=").append(status.firstError)
                .append(", members=").append(status.members)
                .append(", observers=").append(status.observers)
                .append(", preparedMembers=").append(status.preparedMembers)
                .append(", preparedObservers=").append(status.preparedObservers)
                .append(", lastConfigChangeIndex=").append(status.lastConfigChangeIndex)
                .append(", commitIndex=").append(status.commitIndex)
                .append(", lastApplied=").append(status.lastApplied)
                .append(", lastLogIndex=").append(status.lastLogIndex)
                .append(", applyLagMillis=").append(status.applyLagMillis);
    }

    private static String roleName(int roleCode) {
        for (RaftRole role : RaftRole.values()) {
            if (role.code == roleCode) {
                return role.name();
            }
        }
        return "unknown(" + roleCode + ")";
    }

    private void appendLogs(StringBuilder sb, int nodeId) {
        if (cluster == null) {
            return;
        }
        File logDir = null;
        ProcessInfo processInfo = cluster.findNode(nodeId);
        if (processInfo != null) {
            logDir = processInfo.logDir;
        } else {
            try {
                ProcessConfig config = cluster.getConfig(nodeId);
                File logsBase = new File(config.nodeDir, "logs");
                File[] dirs = logsBase.listFiles(File::isDirectory);
                if (dirs != null) {
                    for (File dir : dirs) {
                        if (logDir == null || dir.lastModified() > logDir.lastModified()) {
                            logDir = dir;
                        }
                    }
                }
            } catch (IllegalArgumentException ignored) {
            }
        }
        if (logDir == null) {
            sb.append("  no logs found\n");
            return;
        }
        appendLogTail(sb, new File(logDir, "stderr.log"));
        appendLogTail(sb, new File(logDir, "stdout.log"));
        appendLogTail(sb, new File(logDir, "dongting-server.log"));
    }

    private static void appendLogTail(StringBuilder sb, File file) {
        if (!file.isFile()) {
            return;
        }
        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            long length = raf.length();
            long start = Math.max(0, length - LOG_TAIL_BYTES);
            byte[] bytes = new byte[(int) (length - start)];
            raf.seek(start);
            raf.readFully(bytes);
            String text = new String(bytes, StandardCharsets.UTF_8);
            if (!text.isEmpty()) {
                sb.append("--- ").append(file.getName()).append(" ---\n").append(text);
                if (!text.endsWith("\n")) {
                    sb.append('\n');
                }
            }
        } catch (IOException e) {
            sb.append("--- ").append(file.getName()).append(" unreadable: ").append(e).append('\n');
        }
    }

    private static int leaderId(Map<Integer, QueryStatusResp> statuses) {
        return statuses.values().iterator().next().leaderId;
    }

    private static long deadlineNanos(long timeoutSeconds) {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
    }

    private Set<Integer> discoverCurrentNodes(int groupId) {
        try {
            RaftNode leaderNode = adminClient.getGroupInfoManager().fetchLeader(groupId)
                    .get(Tick.tick(5), TimeUnit.SECONDS).leader;
            if (leaderNode == null) {
                log.debug("No leader found for group {}", groupId);
                return null;
            }
            QueryStatusResp status = adminClient.queryRaftServerStatus(leaderNode.nodeId, groupId)
                    .get(Tick.tick(5), TimeUnit.SECONDS);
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

    /**
     * Close the AdminRaftClient
     */
    public void close() {
        try {
            if (adminClient.getStatus() == AdminRaftClient.STATUS_RUNNING) {
                adminClient.stop(new DtTime(Tick.tick(5), TimeUnit.SECONDS));
            }
            log.info("AdminRaftClient stopped");
        } catch (Exception e) {
            log.warn("Error stopping AdminRaftClient", e);
        }
    }

    private static final class PollResult {
        final int groupId;
        final int[] nodeIds;
        final Map<Integer, QueryStatusResp> statuses = new LinkedHashMap<>();
        final Map<Integer, Exception> errors = new LinkedHashMap<>();

        PollResult(int groupId, int[] nodeIds) {
            this.groupId = groupId;
            this.nodeIds = nodeIds;
        }
    }
}
