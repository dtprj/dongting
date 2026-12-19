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

/**
 * Events for one lock are delivered serially on the client biz executor, alternating between
 * {@link #onAcquired} and {@link #onLost}. Closing a held lock also generates a lost event.
 * A slow listener delays subsequent events, not renewal or reacquisition. The lock's current
 * state may already differ from the event being delivered.
 *
 * @author huangli
 */
public interface AutoRenewalLockListener {

    /**
     * Invoked when the lock is successfully acquired.
     */
    void onAcquired(AutoRenewalLock lock);

    /**
     * Invoked when a held lock expires or is closed.
     */
    void onLost(AutoRenewalLock lock);
}
