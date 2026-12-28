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
import com.github.dtprj.dongting.it.StressIT;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.ProcessInfo;
import com.github.dtprj.dongting.it.support.BootstrapProcessManager.StopResult;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.GroupDefinition;
import com.github.dtprj.dongting.it.support.ConfigFileGenerator.ProcessConfig;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.QueryStatusResp;
import com.github.dtprj.dongting.raft.RaftNode;
import com.github.dtprj.dongting.raft.admin.AdminRaftClient;
import com.github.dtprj.dongting.test.Tick;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.github.dtprj.dongting.it.support.ConfigFileGenerator.DTMQ;

/**
 * Fault injection scheduler that periodically injects faults into the cluster.
 *
 * @author huangli
 */
@SuppressWarnings("BusyWait")
public class FaultInjector extends Thread {
    private static final DtLog log = DtLogs.getLogger(FaultInjector.class);

    private static final int OBSERVER_NODE_ID = StressIT.OBSERVER_ID;
    private static final long CATCH_UP_CHECK_INTERVAL_MILLIS = 1000;
    private static final long CATCH_UP_THRESHOLD = 5000;
    private static final int WAIT_READY_TIMEOUT_SECONDS = 60;
    private static final int CONVERGENCE_TIMEOUT_SECONDS = 30;
    private static final int PROGRESS_TIMEOUT_SECONDS = 60;
    private static final int OBSERVER_CATCH_UP_TIMEOUT_SECONDS = 120;
    private static final int ADMIN_OP_TIMEOUT_SECONDS = 60;

    private final int[] groupIds;
    private final String[] stateMachines;
    private final int[] memberIds;
    private final int intervalSeconds;
    private final int configuredFaultType;
    private final BootstrapProcessManager processManager;
    private final ClusterValidator clusterValidator;
    private final StressState state;
    private final Path baseDir;
    private final boolean fullSize;
    private final int saveSnapshotSeconds;
    private final int mqRetentionMinutes;
    private final AtomicBoolean stopScheduling = new AtomicBoolean();
    private final Random random;

    public final AtomicLong transferLeaderCount = new AtomicLong();
    public final AtomicLong gracefulStopCount = new AtomicLong();
    public final AtomicLong forceKillCount = new AtomicLong();
    public final AtomicLong addObserverCount = new AtomicLong();
    public final AtomicLong removeObserverCount = new AtomicLong();
    public final AtomicLong changeMembersAddCount = new AtomicLong();
    public final AtomicLong changeMembersRemoveCount = new AtomicLong();
    public final AtomicLong successfulInjectionCount = new AtomicLong();
    public final AtomicLong failCount = new AtomicLong();

    public FaultInjector(int[] groupIds, String[] stateMachines, int[] memberIds,
                         BootstrapProcessManager processManager, ClusterValidator clusterValidator,
                         StressState state, Path baseDir, boolean fullSize, int saveSnapshotSeconds,
                         int mqRetentionMinutes, long seed) {
        super("FaultInjector");
        if (groupIds.length == 0 || groupIds.length != stateMachines.length) {
            throw new IllegalArgumentException("invalid group ids/state machines");
        }
        this.groupIds = groupIds.clone();
        this.stateMachines = stateMachines.clone();
        this.memberIds = memberIds;
        this.processManager = processManager;
        this.clusterValidator = clusterValidator;
        this.state = state;
        this.baseDir = baseDir;
        this.fullSize = fullSize;
        this.saveSnapshotSeconds = saveSnapshotSeconds;
        this.mqRetentionMinutes = mqRetentionMinutes;
        this.intervalSeconds = Integer.parseInt(System.getProperty("faultInterval", "60"));
        if (intervalSeconds < 0) {
            throw new IllegalArgumentException("faultInterval must not be negative: " + intervalSeconds);
        }
        String faultType = System.getProperty("faultType");
        if (faultType == null) {
            this.configuredFaultType = -1;
        } else {
            this.configuredFaultType = Integer.parseInt(faultType);
            if (configuredFaultType < 0 || configuredFaultType > 4) {
                throw new IllegalArgumentException("faultType must be in [0,4]: " + configuredFaultType);
            }
        }
        this.random = new Random(seed);
    }

    public void requestStopScheduling() {
        stopScheduling.set(true);
    }

    public int intervalSeconds() {
        return intervalSeconds;
    }

    public long totalInjectionCount() {
        return transferLeaderCount.get() + gracefulStopCount.get() + forceKillCount.get()
                + addObserverCount.get() + removeObserverCount.get()
                + changeMembersAddCount.get() + changeMembersRemoveCount.get();
    }

    @Override
    public void run() {
        try {
            log.info("FaultInjector started, seed={}, interval={}s, faultType={}, groups={}",
                    state.getSeed(), intervalSeconds,
                    configuredFaultType < 0 ? "random" : configuredFaultType, Arrays.toString(groupIds));
            long lastFaultTime = System.nanoTime();
            while (!stopScheduling.get() && !state.isStopRequested()) {
                Thread.sleep(1000);
                if (stopScheduling.get() || state.isStopRequested()) {
                    break;
                }
                if (System.nanoTime() - lastFaultTime >= TimeUnit.SECONDS.toNanos(intervalSeconds)) {
                    try {
                        injectRandomFault();
                    } catch (Throwable e) {
                        failCount.incrementAndGet();
                        throw e;
                    }
                    lastFaultTime = System.nanoTime();
                }
            }
            log.info("FaultInjector stopped");
        } catch (InterruptedException e) {
            log.info("FaultInjector interrupted");
            if (!stopScheduling.get()) {
                state.fail("FaultInjector interrupted unexpectedly", e);
            }
        } catch (Throwable e) {
            state.fail("FaultInjector failed", e);
        }
    }

    /**
     * Detect observer status of each group by querying its leader, and start node 4 when it is already
     * configured as an observer.
     */
    public void detectObserverStatus() throws Exception {
        Map<Integer, QueryStatusResp> statuses = waitForAllLeaderStatuses(
                TimeUnit.SECONDS.toNanos(Tick.tick(60)));
        List<Integer> observedGroups = new ArrayList<>();
        for (int groupId : groupIds) {
            if (statuses.get(groupId).observers.contains(OBSERVER_NODE_ID)) {
                observedGroups.add(groupId);
            }
        }
        if (observedGroups.isEmpty()) {
            log.info("No observer node {} detected in cluster", OBSERVER_NODE_ID);
            return;
        }
        log.info("Observer node {} found in groups {}, starting process", OBSERVER_NODE_ID, observedGroups);
        clusterValidator.getAdminClient().clientAddNode(ItUtil.formatReplicateServers(
                new int[]{OBSERVER_NODE_ID}));
        ProcessInfo observerProcess = findProcess(OBSERVER_NODE_ID);
        if (observerProcess == null || !observerProcess.process.isAlive()) {
            startObserverProcess(statuses, new HashSet<>(observedGroups));
        }
        for (int groupId : observedGroups) {
            waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);
            if (!waitForObserverCatchUp(groupId)) {
                throw new AssertionError("Observer node " + OBSERVER_NODE_ID
                        + " did not catch up, group=" + groupId);
            }
        }
    }

    private void injectRandomFault() throws Exception {
        for (int groupId : groupIds) {
            waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);
        }
        Map<Integer, QueryStatusResp> statuses = new LinkedHashMap<>();
        for (int groupId : groupIds) {
            statuses.put(groupId, getLeaderStatusOrThrow(groupId));
        }
        int faultType = configuredFaultType >= 0 ? configuredFaultType : random.nextInt(5);
        log.info("Injecting fault, type={}, groups={}, leaders={}", faultType, Arrays.toString(groupIds),
                leaderIds(statuses));
        switch (faultType) {
            case 0: {
                int groupId = randomGroup();
                runFault(new int[]{groupId}, () -> transferLeader(groupId, statuses.get(groupId)));
                break;
            }
            case 1:
            case 2: {
                RestartPlan plan = selectRestartTarget(statuses);
                if (plan == null) {
                    log.warn("Skip node restart fault: no safe participating node process");
                    break;
                }
                boolean force = faultType == 2;
                log.info("Injecting {} fault on node {}, affectedGroups={}",
                        force ? "force kill" : "graceful stop",
                        plan.processInfo.config.nodeId, Arrays.toString(plan.affectedGroups));
                runFault(plan.affectedGroups, () -> restartNode(plan.processInfo, force, statuses));
                break;
            }
            case 3: {
                Set<Integer> observers = observerGroups(statuses);
                int groupId = randomGroup();
                Set<Integer> affected = new HashSet<>(observers);
                if (observers.contains(groupId)) {
                    runFault(toIntArray(affected),
                            () -> removeObserver(statuses, observers, groupId));
                } else {
                    affected.add(groupId);
                    runFault(toIntArray(affected),
                            () -> addObserver(statuses, observers, groupId));
                }
                break;
            }
            case 4: {
                int groupId = randomGroup();
                runFault(new int[]{groupId}, () -> changeMembers(groupId, statuses.get(groupId)));
                break;
            }
            default:
                throw new IllegalStateException("Unknown fault type: " + faultType);
        }
    }

    private void runFault(int[] affectedGroups, FaultAction action) throws Exception {
        state.beginFault(affectedGroups);
        try {
            action.run();
            verifyProgressAfterFault();
            successfulInjectionCount.incrementAndGet();
        } finally {
            state.endFault();
        }
    }

    private void verifyProgressAfterFault() throws InterruptedException {
        if (state.isStopRequested() || state.isFailed()) {
            return;
        }
        long recoveryNanos = System.nanoTime();
        state.extendFaultWindow(Tick.tick(PROGRESS_TIMEOUT_SECONDS + 10L));
        long deadline = recoveryNanos + TimeUnit.SECONDS.toNanos(Tick.tick(PROGRESS_TIMEOUT_SECONDS));
        long lastLogNanos = 0;
        while (!state.isStopRequested() && !state.isFailed()) {
            StringBuilder pending = new StringBuilder();
            for (StressStats.Counter counter : state.getStats().progressCounters()) {
                if (counter.lastProgressNanos() - recoveryNanos < 0) {
                    if (pending.length() > 0) {
                        pending.append(", ");
                    }
                    pending.append(counter.getName()).append('=').append(counter.get());
                }
            }
            if (pending.length() == 0) {
                log.info("Progress verified after fault recovery");
                return;
            }
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError("No business progress within " + Tick.tick(PROGRESS_TIMEOUT_SECONDS)
                        + "s after fault recovery");
            }
            if (lastLogNanos == 0 || System.nanoTime() - lastLogNanos > TimeUnit.SECONDS.toNanos(10)) {
                lastLogNanos = System.nanoTime();
                log.info("Waiting for progress after fault recovery: {}", pending);
            }
            Thread.sleep(200);
        }
    }

    private Map<Integer, QueryStatusResp> waitForAllLeaderStatuses(long timeoutNanos) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutNanos;
        Map<Integer, QueryStatusResp> statuses = new LinkedHashMap<>();
        while (System.nanoTime() - deadline < 0) {
            boolean allReady = true;
            for (int groupId : groupIds) {
                QueryStatusResp status = getLeaderStatus(groupId);
                statuses.put(groupId, status);
                if (status == null || !status.isGroupReady() || status.isStopped()) {
                    allReady = false;
                }
            }
            if (allReady) {
                return statuses;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("No ready leader status for all groups within timeout");
    }

    private QueryStatusResp getLeaderStatusOrThrow(int groupId) throws Exception {
        QueryStatusResp resp = getLeaderStatus(groupId);
        if (resp == null) {
            throw new IllegalStateException("No leader status for group " + groupId);
        }
        if (!resp.isGroupReady() || resp.isStopped() || resp.isFatalError()) {
            throw new IllegalStateException("Leader status not ready for group " + groupId + ", node "
                    + resp.nodeId);
        }
        return resp;
    }

    private QueryStatusResp getLeaderStatus(int groupId) {
        AdminRaftClient adminClient = clusterValidator.getAdminClient();
        try {
            RaftNode leaderNode = adminClient.getGroupInfoManager().fetchLeader(groupId)
                    .get(Tick.tick(5), TimeUnit.SECONDS).leader;
            if (leaderNode == null) {
                log.warn("No leader found for group {}", groupId);
                return null;
            }
            return adminClient.queryRaftServerStatus(leaderNode.nodeId, groupId)
                    .get(Tick.tick(5), TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("Failed to get leader status, group={}: {}", groupId, e.getMessage());
            return null;
        }
    }

    private void transferLeader(int groupId, QueryStatusResp leaderStatus) throws Exception {
        int oldLeaderId = leaderStatus.leaderId;
        List<Integer> followers = new ArrayList<>();
        for (int nodeId : leaderStatus.members) {
            if (nodeId != oldLeaderId) {
                followers.add(nodeId);
            }
        }
        if (followers.isEmpty()) {
            throw new IllegalStateException("No follower in group " + groupId + ", members="
                    + leaderStatus.members);
        }
        int newLeaderId = followers.get(random.nextInt(followers.size()));
        int[] nodes = configNodeIds(leaderStatus);
        log.info("Transferring leader, group={}, from={}, to={}, term={}",
                groupId, oldLeaderId, newLeaderId, leaderStatus.term);
        try {
            clusterValidator.getAdminClient().transferLeader(groupId, oldLeaderId, newLeaderId,
                    new DtTime(Tick.tick(30), TimeUnit.SECONDS)).get(Tick.tick(35), TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Transfer leader failed, group=" + groupId
                    + ", from=" + oldLeaderId + ", to=" + newLeaderId, e);
        }
        clusterValidator.waitForLeader(groupId, nodes, newLeaderId, Tick.tick(30));
        waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);
        transferLeaderCount.incrementAndGet();
        log.info("Transfer leader completed, group={}, newLeader={}", groupId, newLeaderId);
    }

    private RestartPlan selectRestartTarget(Map<Integer, QueryStatusResp> statuses) {
        List<RestartPlan> plans = new ArrayList<>();
        for (ProcessInfo processInfo : processManager.getProcesses()) {
            if (!processInfo.process.isAlive()) {
                continue;
            }
            int nodeId = processInfo.config.nodeId;
            List<Integer> affected = new ArrayList<>();
            boolean safe = true;
            for (int groupId : groupIds) {
                QueryStatusResp status = statuses.get(groupId);
                boolean member = status.members.contains(nodeId);
                boolean observer = status.observers.contains(nodeId);
                if (member) {
                    if (status.members.size() < 3) {
                        safe = false;
                        break;
                    }
                    affected.add(groupId);
                } else if (observer) {
                    affected.add(groupId);
                }
            }
            if (!safe || affected.isEmpty()) {
                continue;
            }
            plans.add(new RestartPlan(processInfo, toIntArray(affected)));
        }
        if (plans.isEmpty()) {
            return null;
        }
        return plans.get(random.nextInt(plans.size()));
    }

    private void restartNode(ProcessInfo target, boolean force, Map<Integer, QueryStatusResp> statuses)
            throws Exception {
        int nodeId = target.config.nodeId;
        ProcessConfig config = buildNodeConfig(nodeId, statuses);
        log.info("{} stopping node {}", force ? "Force" : "Graceful", nodeId);
        if (force) {
            if (!processManager.forceStopNode(target, true) || target.process.isAlive()) {
                throw new IllegalStateException("Failed to force stop node " + nodeId);
            }
        } else {
            StopResult result = processManager.stopNode(target, Tick.tick(WAIT_READY_TIMEOUT_SECONDS));
            if (result != StopResult.GRACEFUL) {
                throw new IllegalStateException("Node " + nodeId + " did not stop gracefully: " + result);
            }
        }
        if (!processManager.startNode(config, Tick.tick(WAIT_READY_TIMEOUT_SECONDS))) {
            throw new IllegalStateException("Failed to restart node " + nodeId);
        }
        for (int groupId : groupIds) {
            QueryStatusResp status = statuses.get(groupId);
            if (status.members.contains(nodeId) || status.observers.contains(nodeId)) {
                if (!checkServerGroupReady(nodeId, groupId, WAIT_READY_TIMEOUT_SECONDS)) {
                    throw new IllegalStateException("Group " + groupId + " not ready on node " + nodeId
                            + " after restart");
                }
            }
        }
        for (int groupId : groupIds) {
            waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);
        }
        if (force) {
            forceKillCount.incrementAndGet();
        } else {
            gracefulStopCount.incrementAndGet();
        }
        log.info("Node {} restarted, groups={}", nodeId, Arrays.toString(groupIds));
    }

    private void addObserver(Map<Integer, QueryStatusResp> statuses, Set<Integer> currentObserverGroups,
                             int groupId) throws Exception {
        Set<Integer> targetGroups = new HashSet<>(currentObserverGroups);
        targetGroups.add(groupId);
        log.info("Adding observer {} to group {}, target observer groups={}",
                OBSERVER_NODE_ID, groupId, targetGroups);
        try {
            StopResult stopped = stopObserverProcess();
            if (stopped == StopResult.FORCED) {
                throw new IllegalStateException("Observer process did not stop gracefully before restart");
            }
            AdminRaftClient adminClient = clusterValidator.getAdminClient();
            if (adminClient.getNode(OBSERVER_NODE_ID) == null) {
                adminClient.clientAddNode(ItUtil.formatReplicateServers(new int[]{OBSERVER_NODE_ID}));
            }
            startObserverProcess(buildObserverConfig(statuses, targetGroups));
            QueryStatusResp status = statuses.get(groupId);
            Set<Integer> currentMembers = new HashSet<>(status.members);
            Set<Integer> oldObservers = new HashSet<>(status.observers);
            Set<Integer> newObservers = new HashSet<>(oldObservers);
            newObservers.add(OBSERVER_NODE_ID);
            long prepareIndex = adminClient.prepareChange(groupId,
                    currentMembers, oldObservers, currentMembers, newObservers,
                    new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                    .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
            log.info("Prepared config change to add observer, group={}, prepareIndex={}", groupId, prepareIndex);
            adminClient.commitChange(groupId, prepareIndex,
                    new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                    .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
            log.info("Committed config change to add observer, group={}", groupId);
            for (int g : targetGroups) {
                waitForConvergence(g, CONVERGENCE_TIMEOUT_SECONDS);
                if (!waitForObserverCatchUp(g)) {
                    throw new IllegalStateException("Observer node " + OBSERVER_NODE_ID
                            + " failed to catch up, group=" + g);
                }
            }
            addObserverCount.incrementAndGet();
            log.info("Observer {} added and caught up, group={}, observerGroups={}",
                    OBSERVER_NODE_ID, groupId, targetGroups);
        } catch (Exception e) {
            cleanupObserverState();
            throw e;
        }
    }

    private void removeObserver(Map<Integer, QueryStatusResp> statuses, Set<Integer> currentObserverGroups,
                                int groupId) throws Exception {
        Set<Integer> targetGroups = new HashSet<>(currentObserverGroups);
        targetGroups.remove(groupId);
        log.info("Removing observer {} from group {}, target observer groups={}",
                OBSERVER_NODE_ID, groupId, targetGroups);
        AdminRaftClient adminClient = clusterValidator.getAdminClient();
        QueryStatusResp status = statuses.get(groupId);
        Set<Integer> currentMembers = new HashSet<>(status.members);
        Set<Integer> oldObservers = new HashSet<>(status.observers);
        Set<Integer> newObservers = new HashSet<>(oldObservers);
        newObservers.remove(OBSERVER_NODE_ID);
        long prepareIndex = adminClient.prepareChange(groupId,
                currentMembers, oldObservers, currentMembers, newObservers,
                new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
        log.info("Prepared config change to remove observer, group={}, prepareIndex={}",
                groupId, prepareIndex);
        adminClient.commitChange(groupId, prepareIndex,
                new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
        log.info("Committed config change to remove observer, group={}", groupId);
        waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);

        StopResult stopped = stopObserverProcess();
        if (stopped == StopResult.FORCED) {
            throw new IllegalStateException("Observer node " + OBSERVER_NODE_ID + " did not stop gracefully");
        }
        if (targetGroups.isEmpty()) {
            if (adminClient.getNode(OBSERVER_NODE_ID) != null) {
                adminClient.clientRemoveNode(OBSERVER_NODE_ID);
            }
        } else {
            startObserverProcess(buildObserverConfig(statuses, targetGroups));
            for (int g : targetGroups) {
                waitForConvergence(g, CONVERGENCE_TIMEOUT_SECONDS);
                if (!waitForObserverCatchUp(g)) {
                    throw new IllegalStateException("Observer node " + OBSERVER_NODE_ID
                            + " failed to catch up, group=" + g);
                }
            }
        }
        removeObserverCount.incrementAndGet();
        log.info("Observer {} removed, group={}, observerGroups={}",
                OBSERVER_NODE_ID, groupId, targetGroups);
    }

    private void changeMembers(int groupId, QueryStatusResp leaderStatus) throws Exception {
        int currentLeaderId = leaderStatus.leaderId;
        Set<Integer> currentMembers = new HashSet<>(leaderStatus.members);
        Set<Integer> targetMembers;
        if (currentMembers.size() == 3) {
            int nodeToRemove = -1;
            for (int nodeId : currentMembers) {
                if (nodeId != currentLeaderId) {
                    nodeToRemove = nodeId;
                    break;
                }
            }
            if (nodeToRemove < 0) {
                throw new IllegalStateException("No follower to remove, group=" + groupId);
            }
            targetMembers = new HashSet<>(currentMembers);
            targetMembers.remove(nodeToRemove);
            log.info("Changing members, group={}, from={}, to={}, removing={}",
                    groupId, currentMembers, targetMembers, nodeToRemove);
        } else if (currentMembers.size() == 2) {
            int nodeToAdd = -1;
            for (int nodeId : memberIds) {
                if (!currentMembers.contains(nodeId)) {
                    nodeToAdd = nodeId;
                    break;
                }
            }
            if (nodeToAdd < 0) {
                throw new IllegalStateException("No node to add from " + Arrays.toString(memberIds)
                        + ", group=" + groupId);
            }
            ProcessInfo target = findProcess(nodeToAdd);
            if (target == null || !target.process.isAlive()) {
                throw new IllegalStateException("Node " + nodeToAdd + " process is not running");
            }
            targetMembers = new HashSet<>(currentMembers);
            targetMembers.add(nodeToAdd);
            log.info("Changing members, group={}, from={}, to={}, adding={}",
                    groupId, currentMembers, targetMembers, nodeToAdd);
        } else {
            throw new IllegalStateException("Unexpected member count for group " + groupId + ": "
                    + currentMembers);
        }

        Set<Integer> oldObservers = new HashSet<>(leaderStatus.observers);
        AdminRaftClient adminClient = clusterValidator.getAdminClient();
        long prepareIndex = adminClient.prepareChange(groupId,
                currentMembers, oldObservers, targetMembers, oldObservers,
                new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
        log.info("Prepared member change, group={}, prepareIndex={}", groupId, prepareIndex);
        adminClient.commitChange(groupId, prepareIndex,
                new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
        waitForConvergence(groupId, CONVERGENCE_TIMEOUT_SECONDS);

        if (currentMembers.size() == 3) {
            changeMembersRemoveCount.incrementAndGet();
        } else {
            changeMembersAddCount.incrementAndGet();
        }
        log.info("Member change completed, group={}, members={}", groupId, targetMembers);
    }

    private int waitForConvergence(int groupId, int timeoutSeconds) throws Exception {
        log.info("Wait cluster convergence, group={}, timeout={}s", groupId, timeoutSeconds);
        int leaderId = clusterValidator.waitForClusterConsistencyAutoDiscover(groupId, Tick.tick(timeoutSeconds));
        log.info("Cluster converged, group={}, leader={}", groupId, leaderId);
        return leaderId;
    }

    private boolean checkServerGroupReady(int nodeId, int groupId, int timeoutSeconds)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Tick.tick(timeoutSeconds));
        while (System.nanoTime() - deadline < 0) {
            QueryStatusResp resp = null;
            try {
                AdminRaftClient c = clusterValidator.getAdminClient();
                resp = c.queryRaftServerStatus(nodeId, groupId).get(Tick.tick(5), TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                log.warn("Failed to check server ready, node={}, group={}: {}",
                        nodeId, groupId, e.toString());
            }
            if (resp != null) {
                if (resp.nodeId != nodeId || resp.groupId != groupId) {
                    throw new AssertionError("Status identity mismatch, expected node=" + nodeId
                            + ", group=" + groupId + ", actual node=" + resp.nodeId
                            + ", group=" + resp.groupId);
                }
                if (resp.isInitFailed()) {
                    throw new AssertionError("init failed on node " + nodeId + ", group=" + groupId);
                }
                if (resp.isFatalError()) {
                    throw new AssertionError("group fatal error on node " + nodeId + ", group=" + groupId);
                }
                if (resp.isInitFinished()) {
                    if (resp.isShouldStop()) {
                        throw new AssertionError("group stopped on node " + nodeId + ", group=" + groupId);
                    }
                    return true;
                }
            }
            Thread.sleep(500);
        }
        return false;
    }

    private boolean waitForObserverCatchUp(int groupId) throws InterruptedException {
        AdminRaftClient adminClient = clusterValidator.getAdminClient();
        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(Tick.tick(OBSERVER_CATCH_UP_TIMEOUT_SECONDS));
        while (System.nanoTime() - deadline < 0) {
            try {
                QueryStatusResp leaderStatus = getLeaderStatus(groupId);
                if (leaderStatus == null) {
                    Thread.sleep(CATCH_UP_CHECK_INTERVAL_MILLIS);
                    continue;
                }
                QueryStatusResp observerStatus = adminClient.queryRaftServerStatus(OBSERVER_NODE_ID, groupId)
                        .get(Tick.tick(5), TimeUnit.SECONDS);
                if (observerStatus.isStopped() || observerStatus.isInitFailed()
                        || observerStatus.isFatalError()) {
                    log.error("Observer node {} group {} is stopped, shouldStop={}, fatalError={}",
                            OBSERVER_NODE_ID, groupId, observerStatus.isShouldStop(),
                            observerStatus.isFatalError());
                    return false;
                }
                if (!observerStatus.isGroupReady()) {
                    Thread.sleep(CATCH_UP_CHECK_INTERVAL_MILLIS);
                    continue;
                }
                long diff = leaderStatus.commitIndex - observerStatus.commitIndex;
                if (diff <= CATCH_UP_THRESHOLD && observerStatus.applyLagMillis <= 1000) {
                    log.info("Observer node {} caught up, group={}, leaderCommit={}, observerCommit={}",
                            OBSERVER_NODE_ID, groupId, leaderStatus.commitIndex, observerStatus.commitIndex);
                    return true;
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                log.debug("Error checking observer catch up status, group={}: {}", groupId, e.getMessage());
            }
            Thread.sleep(CATCH_UP_CHECK_INTERVAL_MILLIS);
        }
        log.error("Timeout waiting for observer node {} to catch up, group={}", OBSERVER_NODE_ID, groupId);
        return false;
    }

    private void startObserverProcess(Map<Integer, QueryStatusResp> statuses, Set<Integer> targetGroups)
            throws Exception {
        startObserverProcess(buildObserverConfig(statuses, targetGroups));
    }

    private void startObserverProcess(ProcessConfig config) throws Exception {
        log.info("Starting observer node {} process", OBSERVER_NODE_ID);
        if (!processManager.startNode(config, Tick.tick(WAIT_READY_TIMEOUT_SECONDS))) {
            throw new IllegalStateException("Failed to start observer process, node=" + OBSERVER_NODE_ID);
        }
        log.info("Observer node {} process started", OBSERVER_NODE_ID);
    }

    private ProcessConfig buildNodeConfig(int nodeId, Map<Integer, QueryStatusResp> statuses) throws Exception {
        List<GroupDefinition> definitions = new ArrayList<>();
        for (int i = 0; i < groupIds.length; i++) {
            QueryStatusResp status = statuses.get(groupIds[i]);
            if (nodeId == OBSERVER_NODE_ID && !status.observers.contains(OBSERVER_NODE_ID)) {
                continue;
            }
            definitions.add(createGroupDefinition(i, status, false));
        }
        return new ConfigFileGenerator.ClusterConfigBuilder(StressIT.ALL_NODE_IDS, new int[]{nodeId}, baseDir,
                definitions.toArray(new GroupDefinition[0])).build().get(0);
    }

    private ProcessConfig buildObserverConfig(Map<Integer, QueryStatusResp> statuses, Set<Integer> targetGroups)
            throws Exception {
        List<GroupDefinition> definitions = new ArrayList<>();
        for (int i = 0; i < groupIds.length; i++) {
            if (targetGroups.contains(groupIds[i])) {
                definitions.add(createGroupDefinition(i, statuses.get(groupIds[i]), true));
            }
        }
        return new ConfigFileGenerator.ClusterConfigBuilder(StressIT.ALL_NODE_IDS,
                new int[]{OBSERVER_NODE_ID}, baseDir,
                definitions.toArray(new GroupDefinition[0])).build().get(0);
    }

    private GroupDefinition createGroupDefinition(int index, QueryStatusResp status, boolean addObserver) {
        Set<Integer> observers = new HashSet<>(status.observers);
        if (addObserver) {
            observers.add(OBSERVER_NODE_ID);
        }
        GroupDefinition group = new GroupDefinition(groupIds[index], stateMachines[index],
                toIntArray(status.members), toIntArray(observers));
        group = ItUtil.withStressStorage(group, fullSize);
        group = ItUtil.withSnapshotSeconds(group, saveSnapshotSeconds);
        if (DTMQ.equalsIgnoreCase(stateMachines[index])) {
            group.override("logRetentionMinutes", mqRetentionMinutes);
        }
        return group;
    }

    private StopResult stopObserverProcess() throws InterruptedException {
        ProcessInfo processInfo = findProcess(OBSERVER_NODE_ID);
        if (processInfo == null || !processInfo.process.isAlive()) {
            return StopResult.NOT_RUNNING;
        }
        log.info("Stopping observer node {} process", OBSERVER_NODE_ID);
        StopResult result = processManager.stopNode(processInfo, Tick.tick(WAIT_READY_TIMEOUT_SECONDS));
        if (result == StopResult.FORCED) {
            log.error("Observer node {} did not stop gracefully", OBSERVER_NODE_ID);
        }
        return result;
    }

    private ProcessInfo findProcess(int nodeId) {
        for (ProcessInfo pi : processManager.getProcesses()) {
            if (pi.config.nodeId == nodeId) {
                return pi;
            }
        }
        return null;
    }

    private void cleanupObserverState() {
        AdminRaftClient adminClient = clusterValidator.getAdminClient();
        for (int groupId : groupIds) {
            try {
                QueryStatusResp leaderStatus = getLeaderStatus(groupId);
                if (leaderStatus == null || !leaderStatus.isGroupReady() || leaderStatus.isStopped()
                        || !leaderStatus.observers.contains(OBSERVER_NODE_ID)) {
                    continue;
                }
                Set<Integer> currentMembers = new HashSet<>(leaderStatus.members);
                Set<Integer> oldObservers = new HashSet<>(leaderStatus.observers);
                Set<Integer> newObservers = new HashSet<>(oldObservers);
                newObservers.remove(OBSERVER_NODE_ID);
                long prepareIndex = adminClient.prepareChange(groupId,
                        currentMembers, oldObservers, currentMembers, newObservers,
                        new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                        .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
                adminClient.commitChange(groupId, prepareIndex,
                        new DtTime(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS))
                        .get(Tick.tick(ADMIN_OP_TIMEOUT_SECONDS), TimeUnit.SECONDS);
                log.info("Cleaned up observer from group {} config", groupId);
            } catch (Exception e) {
                log.warn("Failed to clean up observer from group {} config: {}", groupId, e.getMessage());
            }
        }
        try {
            stopObserverProcess();
        } catch (Exception e) {
            log.warn("Failed to stop observer process during cleanup: {}", e.getMessage());
        }
        try {
            adminClient.clientRemoveNode(OBSERVER_NODE_ID);
        } catch (Exception e) {
            log.warn("Failed to remove observer node locally: {}", e.getMessage());
        }
    }

    private int[] configNodeIds(QueryStatusResp status) {
        Set<Integer> ids = new HashSet<>(status.members);
        ids.addAll(status.observers);
        return toIntArray(ids);
    }

    private int randomGroup() {
        return groupIds[random.nextInt(groupIds.length)];
    }

    private String leaderIds(Map<Integer, QueryStatusResp> statuses) {
        StringBuilder sb = new StringBuilder();
        for (int groupId : groupIds) {
            if (sb.length() > 0) {
                sb.append(", ");
            }
            sb.append(groupId).append('=').append(statuses.get(groupId).leaderId);
        }
        return sb.toString();
    }

    private Set<Integer> observerGroups(Map<Integer, QueryStatusResp> statuses) {
        Set<Integer> groups = new HashSet<>();
        for (int groupId : groupIds) {
            if (statuses.get(groupId).observers.contains(OBSERVER_NODE_ID)) {
                groups.add(groupId);
            }
        }
        return groups;
    }

    private static int[] toIntArray(Set<Integer> ids) {
        return ids.stream().mapToInt(Integer::intValue).toArray();
    }

    private static int[] toIntArray(List<Integer> ids) {
        return ids.stream().mapToInt(Integer::intValue).toArray();
    }

    @FunctionalInterface
    private interface FaultAction {
        void run() throws Exception;
    }

    private static final class RestartPlan {
        final ProcessInfo processInfo;
        final int[] affectedGroups;

        RestartPlan(ProcessInfo processInfo, int[] affectedGroups) {
            this.processInfo = processInfo;
            this.affectedGroups = affectedGroups;
        }
    }
}
