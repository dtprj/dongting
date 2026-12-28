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
package com.github.dtprj.dongting.net;

import com.github.dtprj.dongting.common.CallbackFuture;
import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.DtUtil;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * An RPC callback that completes with the full response packet.
 */
public final class RpcFuture<T> extends CallbackFuture<ReadPacket<T>> implements RpcCallback<T> {
    public RpcFuture() {
    }

    public RpcFuture(Executor executor) {
        super(executor);
    }

    /** Wait for the last attempt even on timeout or interruption so the caller can safely reuse its input. */
    public static <T> T waitForRpc(CompletableFuture<T> f, DtTime timeout) {
        try {
            return f.get(timeout.rest(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            DtUtil.waitAndRelease(f);
            DtUtil.restoreInterruptStatus();
            throw new NetException("interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof NetTimeoutException) {
                throw ((NetTimeoutException) cause).copyForCaller();
            }
            if (DtUtil.rootCause(cause) instanceof InterruptedException) {
                DtUtil.restoreInterruptStatus();
            }
            throw new NetException(e);
        } catch (TimeoutException e) {
            DtUtil.waitAndRelease(f);
            throw new NetTimeoutException("timeout: " + timeout.getTimeout(TimeUnit.MILLISECONDS) + "ms", e);
        }
    }
}
