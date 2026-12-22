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
package com.github.dtprj.dongting.dtkv;

import com.github.dtprj.dongting.common.DtTime;
import com.github.dtprj.dongting.common.LifeCircle;

/**
 * Call {@link #start()} to acquire the lock and renew its lease in the background. If the lease
 * expires, the client tries to acquire the lock again. A typical use is leader election.
 * The client retries failures without waiting for the {@link AutoRenewalLockListener}.
 *
 * @see AutoRenewalLockListener
 * @author huangli
 */
public interface AutoRenewalLock extends LifeCircle {
    /**
     * Detect whether the current client is the owner of the lock. This method returns immediately and will not
     * throw any exception.
     *
     * <p>
     * NOTICE: return false does not mean the lock is not held by current client, because the network error may
     * cause the remote status is unknown to the client.
     *
     * @return True if and only if the current client is guaranteed to be the owner of the lock
     * AND the lease has not expired. False means either the client is not the owner of the lock,
     * or the ownership status cannot be determined (e.g., due to a network error).
     */
    boolean isHeldByCurrentClient();

    /**
     * Get the remaining lease time in milliseconds, return 0 if the lease has expired or the current client is not
     * the owner of the lock or the ownership status cannot be determined (e.g., due to a network error).
     *
     * @return the remaining lease time in milliseconds
     */
    long getLeaseRestMillis();

    /**
     * Start acquiring and renewing the lock in the background using the configured lease duration.
     */
    @Override
    void start();

    /**
     * Remove the lock from the client even if it was never started. If started, stop acquisition
     * and renewal and attempt to release the lock asynchronously without waiting for listeners.
     */
    @Override
    void stop(DtTime timeout);
}
