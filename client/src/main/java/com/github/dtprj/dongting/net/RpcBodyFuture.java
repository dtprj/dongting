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

import com.github.dtprj.dongting.common.DtFuture;

import java.util.concurrent.Executor;

/**
 * An RPC callback that completes with the response body, or null for a one-way request.
 */
public final class RpcBodyFuture<T> extends DtFuture<T> implements RpcCallback<T> {
    public RpcBodyFuture() {
    }

    public RpcBodyFuture(Executor executor) {
        super(executor);
    }

    @Override
    public void call(ReadPacket<T> result, Throwable ex) {
        fire(result == null ? null : result.body, ex);
    }
}
