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

import com.github.dtprj.dongting.codec.PbException;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.dtkv.KvCodes;
import com.github.dtprj.dongting.dtkv.KvException;
import com.github.dtprj.dongting.net.CmdCodes;
import com.github.dtprj.dongting.net.NetCodeException;
import com.github.dtprj.dongting.net.NetException;
import com.github.dtprj.dongting.net.NetTimeoutException;
import com.github.dtprj.dongting.net.RpcFuture;
import com.github.dtprj.dongting.raft.RaftException;
import org.junit.jupiter.api.Test;

import java.net.ConnectException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.github.dtprj.dongting.it.support.StressState.isExpectedTransient;
import static com.github.dtprj.dongting.test.Tick.tick;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StressStateTest {
    @Test
    void testRpcFailureInFaultWindow() {
        assertFalse(isExpectedTransient(syncFailure(new PbException("record queueId mismatch"))));
        assertFalse(isExpectedTransient(syncFailure(new IllegalStateException("unexpected state"))));
        assertFalse(isExpectedTransient(syncFailure(new NetException("command not match"))));
        assertFalse(isExpectedTransient(syncFailure(new NetCodeException(CmdCodes.SYS_ERROR, "error"))));

        assertTrue(isExpectedTransient(syncFailure(new NetException("channel closed"))));
        assertTrue(isExpectedTransient(syncFailure(new NetTimeoutException("timeout"))));
        assertTrue(isExpectedTransient(syncFailure(new RaftException("connect to leader 1 fail",
                new NetException(new ConnectException())))));
        assertTrue(isExpectedTransient(syncFailure(new NetCodeException(CmdCodes.RAFT_GROUP_STOPPED, "shutdown"))));
        NetException notOwner = syncFailure(new KvException(KvCodes.NOT_OWNER));
        assertFalse(isExpectedTransient(notOwner));
        assertTrue(isExpectedTransient(notOwner, KvCodes.NOT_OWNER));
    }

    private static NetException syncFailure(Exception e) {
        return assertThrows(NetException.class, () -> RpcFuture.waitForRpc(
                CompletableFuture.failedFuture(e), new DtTime(tick(1), TimeUnit.SECONDS)));
    }
}
