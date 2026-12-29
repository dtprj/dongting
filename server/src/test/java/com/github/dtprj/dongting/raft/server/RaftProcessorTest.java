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
package com.github.dtprj.dongting.raft.server;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.Timestamp;
import com.github.dtprj.dongting.fiber.BaseFiberTest;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.DtChannel;
import com.github.dtprj.dongting.net.HostPort;
import com.github.dtprj.dongting.net.ReqContext;
import com.github.dtprj.dongting.net.WritePacket;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.impl.GroupComponents;
import com.github.dtprj.dongting.raft.impl.LinearTaskRunner;
import com.github.dtprj.dongting.raft.impl.RaftMember;
import com.github.dtprj.dongting.raft.impl.RaftNodeEx;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftTask;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.impl.TailCache;
import com.github.dtprj.dongting.raft.store.LogHeader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class RaftProcessorTest extends BaseFiberTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testGroupStopRetryable(boolean retryable) {
        WriteRequest req = new WriteRequest();
        RaftProcessor.writeErrorResp(new ReqInfo<>(null, req, null), new GroupStopException(retryable));
        assertEquals(CmdCodes.RAFT_GROUP_STOPPED, req.resp.respCode);
        assertEquals("retryable=" + retryable, new String(req.resp.extra, StandardCharsets.UTF_8));
    }

    @Test
    void testCleanPendingTasksByShutdown() throws Exception {
        ServerTestBase base = new ServerTestBase(false);
        ServerTestBase.ServerInfo server = base.createServer(1, base.replicateServers(1), "1", "");
        try {
            base.waitStart(server);
            GroupComponents gc = server.gc;
            WriteRequest pending = new WriteRequest();
            gc.fiberGroup.getExecutor().submit(() -> {
                // Shut down in the same turn so the pending entry cannot be applied.
                long index = LinearTaskRunner.lastIndex(gc.raftStatus) + 1;
                pending.task.reqData.index = index;
                gc.raftStatus.tailCache.put(index, pending.task);
                gc.fiberGroup.requestShutdown();
            }).get(tick(5), TimeUnit.SECONDS);
            gc.fiberGroup.shutdownFuture.get(tick(5), TimeUnit.SECONDS);
            assertEquals(CmdCodes.RAFT_GROUP_STOPPED, pending.resp.respCode);
            assertEquals("retryable=false", new String(pending.resp.extra, StandardCharsets.UTF_8));
            assertEquals(0, gc.raftStatus.tailCache.pendingCount);
            assertEquals(0, gc.raftStatus.tailCache.size());
        } finally {
            base.waitStop(server);
        }
    }

    @Test
    void testCleanPendingTasksByInstallSnapshot() throws Exception {
        doInFiber(() -> {
            RaftStatusImpl rs = new RaftStatusImpl(1, new Timestamp());
            rs.tailCache = new TailCache(new RaftGroupConfigEx(1, "1,2", ""), rs);

            WriteRequest snapshot = new WriteRequest();
            snapshot.task.reqData.index = 2;
            rs.tailCache.put(2, snapshot.task);
            rs.tailCache.cleanAll(new RaftException("install snapshot"));
            assertEquals(CmdCodes.SYS_ERROR, snapshot.resp.respCode);
            assertEquals(0, rs.tailCache.pendingCount);
            assertEquals(0, rs.tailCache.size());
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testNotLeaderBeforeAndAfterAppend(boolean higherTerm) throws Exception {
        doInFiber(() -> {
            GroupComponents gc = new GroupComponents();
            gc.groupConfig = new RaftGroupConfigEx(1, "1,2", "");
            RaftStatusImpl rs = new RaftStatusImpl(1, new Timestamp());
            gc.raftStatus = rs;
            rs.setRole(RaftRole.leader);
            RaftNodeEx node = new RaftNodeEx(2, new HostPort("127.0.0.1", 10002), false, null);
            rs.members = List.of(new RaftMember(2, false, node, fiberGroup));
            rs.replicateList = rs.members;
            rs.needRepCondition = fiberGroup.newCondition("needRep");
            rs.tailCache = new TailCache(gc.groupConfig, rs);

            WriteRequest pending = new WriteRequest();
            pending.task.reqData.index = 1;
            rs.tailCache.put(1, pending.task);
            try {
                if (higherTerm) {
                    RaftUtil.incrTerm(2, rs, 2, "test");
                    RaftUtil.updateLeader(rs, 2);
                } else {
                    RaftUtil.changeToFollower(rs, 2, "test");
                }
                assertSame(pending.task, rs.tailCache.get(1));
                assertEquals(CmdCodes.NOT_RAFT_LEADER, pending.resp.respCode);
                assertEquals("leaderId=2;retryable=false", new String(pending.resp.extra, StandardCharsets.UTF_8));

                WriteRequest rejected = new WriteRequest();
                new LinearTaskRunner(gc).raftExec(List.of(rejected.task));
                assertEquals(CmdCodes.NOT_RAFT_LEADER, rejected.resp.respCode);
                assertEquals("leaderId=2;retryable=true", new String(rejected.resp.extra, StandardCharsets.UTF_8));
            } finally {
                rs.tailCache.cleanAll();
            }
        });
    }

    private static class WriteRequest implements RaftCallback, ReqContext {
        final RaftTask task = new RaftTask(RaftReqData.build(LogHeader.TYPE_NORMAL, 1), null, null, null, false, this);
        WritePacket resp;

        @Override
        public void success(long raftIndex, Object result) {
            throw new AssertionError();
        }

        @Override
        public void fail(Throwable ex) {
            RaftProcessor.writeErrorResp(new ReqInfo<>(null, this, null), ex);
        }

        @Override
        public void writeRespInBizThreads(WritePacket resp) {
            this.resp = resp;
        }

        @Override
        public DtTime getTimeout() {
            return null;
        }

        @Override
        public DtChannel getDtChannel() {
            return null;
        }
    }
}
