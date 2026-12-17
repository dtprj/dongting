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
package com.github.dtprj.dongting.common;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * The optional executor dispatches callback completion, not actions registered on the future.
 */
public abstract class DtFuture<T> extends CompletableFuture<T> {
    private Executor executor;

    protected DtFuture() {
    }

    protected DtFuture(Executor executor) {
        this.executor = executor;
    }

    protected final void fire(T result, Throwable ex) {
        Executor executor = this.executor;
        if (executor == null) {
            fire0(result, ex);
        } else {
            executor.execute(() -> {
                fire0(result, ex);
                this.executor = null; // Don't retain the client through a completed future.
            });
        }
    }

    private void fire0(T result, Throwable ex) {
        if (ex == null) {
            complete(result);
        } else {
            completeExceptionally(ex);
        }
    }
}
